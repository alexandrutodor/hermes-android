import 'dart:async';
import 'dart:convert';

import 'package:crypto/crypto.dart';

import 'connection_manager.dart';
import 'gateway_turn_coordinator.dart';
import 'gateway_turn_journal.dart';
import 'ws_client.dart';

typedef DesktopAsyncEventCallback =
    void Function(String mobileSessionId, StreamEvent event);
typedef DesktopConnectionCallback =
    void Function(DesktopConnectionState connectionState);

enum DesktopConnectionState {
  disconnected,
  connecting,
  connected,
  reconnecting,
}

/// Snapshot of a session's live state on the Hermes gateway.
class DesktopSessionState {
  final String sessionId;
  final bool isRunning;
  final String? inflightUser;
  final String? inflightAssistant;
  final bool isStreaming;
  final String? error;
  final Map<String, dynamic>? pendingApproval;
  final Map<String, dynamic>? pendingClarify;
  final List<Map<String, dynamic>> messages;
  final bool replayTruncated;

  const DesktopSessionState({
    required this.sessionId,
    required this.isRunning,
    this.inflightUser,
    this.inflightAssistant,
    this.isStreaming = false,
    this.error,
    this.pendingApproval,
    this.pendingClarify,
    this.messages = const [],
    this.replayTruncated = false,
  });
}

class DesktopActiveTurn {
  final String mobileSessionId;
  final String gatewaySessionId;
  final String prompt;
  String assistantText = '';
  bool isStreaming = false;
  bool isRunning = true;
  String? error;
  Map<String, dynamic>? pendingApproval;
  Map<String, dynamic>? pendingClarify;
  final Completer<void> completion = Completer<void>();

  DesktopActiveTurn({
    required this.mobileSessionId,
    required this.gatewaySessionId,
    required this.prompt,
  });
}

/// Authenticated JSON-RPC transport for a Hermes Desktop remote gateway.
///
/// The mobile OpenAI-compatible endpoint remains available for legacy
/// profiles. When a connection supplies [SavedConnection.desktopGatewayUrl],
/// chat writes and interactive events use this one Desktop session transport.
class DesktopGatewayClient {
  final String _connectionId;
  final String _baseUrl;
  final DashboardClient _dashboard;
  final String _documentProfile;
  WsClient? _ws;
  Future<WsClient>? _connecting;
  final Map<String, String> _gatewaySessionIds = {};
  final Map<String, WsClient> _boundClients = {};
  final Map<String, Future<_DesktopGatewaySession>> _sessionConnections = {};
  final Map<String, int> _lastSeenSeq = {};
  String? _replayEpoch;
  final Map<String, DesktopActiveTurn> _activeTurns = {};
  final Map<String, List<StreamCallback>> _screenSessionListeners = {};
  final List<DesktopAsyncEventCallback> _asyncEventListeners = [];
  final List<DesktopConnectionCallback> _connectionListeners = [];
  DesktopAsyncEventCallback? _asyncEventListener;
  DesktopConnectionCallback? _connectionListener;
  GatewayTurnCoordinatorRegistry? _turnCoordinatorRegistry;

  static const _asyncEventTypes = {
    'background.complete',
    'review.summary',
    'notification.show',
    'notification.clear',
    'subagent.spawn_requested',
    'subagent.start',
    'subagent.thinking',
    'subagent.tool',
    'subagent.progress',
    'subagent.complete',
  };

  DesktopGatewayClient._({
    required this._connectionId,
    required this._baseUrl,
    required this._dashboard,
    required this._documentProfile,
  });

  factory DesktopGatewayClient.fromConnection(SavedConnection connection) {
    final raw = connection.desktopGatewayUrl?.trim() ?? '';
    if (raw.isEmpty) {
      throw ArgumentError('A Desktop Gateway URL is required for this feature');
    }
    final normalized = raw.contains('://') ? raw : 'https://$raw';
    final uri = Uri.tryParse(normalized);
    if (uri == null ||
        uri.host.isEmpty ||
        (uri.scheme != 'http' && uri.scheme != 'https')) {
      throw ArgumentError('Desktop Gateway URL must be an http(s) URL');
    }
    final baseUri = uri.replace(query: '', fragment: '');
    final pathPrefix = baseUri.path == '/' ? '' : baseUri.path;
    final port = baseUri.hasPort
        ? baseUri.port
        : baseUri.scheme == 'https'
        ? 443
        : 80;
    final baseUrl = SavedConnection.joinBaseUrl(
      '${baseUri.scheme}://${baseUri.host}:$port',
      pathPrefix,
    );
    return DesktopGatewayClient._(
      connectionId: connection.id,
      baseUrl: baseUrl,
      dashboard: DashboardClient(
        host: baseUri.host,
        port: port,
        useHttps: baseUri.scheme == 'https',
        pathPrefix: pathPrefix,
        username: connection.dashboardUsername,
        password: connection.dashboardPassword,
      ),
      documentProfile: documentIntakeProfileForConnection(connection),
    );
  }

  Future<_DesktopGatewaySession> _connect(String mobileSessionId) {
    final existing = _sessionConnections[mobileSessionId];
    if (existing != null) return existing;
    final connection = _connectSession(mobileSessionId);
    _sessionConnections[mobileSessionId] = connection;
    return connection.whenComplete(() {
      if (identical(_sessionConnections[mobileSessionId], connection)) {
        _sessionConnections.remove(mobileSessionId);
      }
    });
  }

  Future<_DesktopGatewaySession> _connectSession(String mobileSessionId) async {
    final client = await _ensureConnected();
    final mappedSessionId = _gatewaySessionIds[mobileSessionId];
    if (mappedSessionId != null &&
        identical(_boundClients[mobileSessionId], client)) {
      return _DesktopGatewaySession(client, mappedSessionId);
    }
    final session = await _resumeOrCreate(client, mobileSessionId);
    _gatewaySessionIds[mobileSessionId] = session.sessionId;
    _boundClients[mobileSessionId] = client;
    return session;
  }

  Future<WsClient> _ensureConnected() {
    final existing = _ws;
    if (existing != null && existing.isConnected) {
      return Future<WsClient>.value(existing);
    }
    final connecting = _connecting;
    if (connecting != null) return connecting;
    final opening = _openClient(existing != null);
    _connecting = opening;
    return opening.whenComplete(() {
      if (identical(_connecting, opening)) _connecting = null;
    });
  }

  Future<WsClient> _openClient(bool reconnecting) async {
    _notifyConnectionState(
      reconnecting
          ? DesktopConnectionState.reconnecting
          : DesktopConnectionState.connecting,
    );
    _ws?.close();
    _ws = null;
    _boundClients.clear();
    final ticket = await _dashboard.mintWebSocketTicket();
    final client = WsClient(_baseUrl, ticket: ticket);
    _installAsyncEventBridge(client);
    client.onConnectionChanged = (connected) {
      if (connected) {
        _notifyConnectionState(DesktopConnectionState.connected);
      } else if (identical(_ws, client)) {
        _boundClients.clear();
        _notifyConnectionState(DesktopConnectionState.disconnected);
      }
    };
    try {
      await client.connect();
      await client.waitForGatewayReady();
      _ws = client;
      return client;
    } catch (_) {
      client.close();
      if (identical(_ws, client)) _ws = null;
      _notifyConnectionState(DesktopConnectionState.disconnected);
      rethrow;
    }
  }

  Future<_DesktopGatewaySession> _resumeOrCreate(
    WsClient client,
    String mobileSessionId,
  ) async {
    try {
      final state = await client.resumeSessionState(
        _gatewaySessionIds[mobileSessionId] ?? mobileSessionId,
      );
      final sessionId = state['session_id']?.toString() ?? mobileSessionId;
      return _DesktopGatewaySession(client, sessionId, resumeState: state);
    } on JsonRpcError catch (error) {
      if (error.code != 4007 &&
          !error.message.toLowerCase().contains('session not found')) {
        rethrow;
      }
      final sessionId = await client.createOrResumeSession(mobileSessionId);
      return _DesktopGatewaySession(client, sessionId);
    }
  }

  Future<void> ensureSession(String sessionId) async {
    await _connect(sessionId);
  }

  /// Creates the source-only recovery-v2 registry without changing any legacy
  /// session, submit, interrupt, or event route in this client.
  GatewayTurnCoordinatorRegistry enableTurnRecoveryCoordinator({
    GatewayTurnJournal? journal,
  }) {
    return _turnCoordinatorRegistry ??= GatewayTurnCoordinatorRegistry(
      connectionId: _connectionId,
      endpointDigest: sha256.convert(utf8.encode(_baseUrl)).toString(),
      journal: journal ?? GatewayTurnJournal(),
      freshSocketFactory: () async {
        final ticket = await _dashboard.mintWebSocketTicket();
        return WsClient(_baseUrl, ticket: ticket);
      },
    );
  }

  void setConnectionListener(DesktopConnectionCallback? listener) {
    _connectionListener = listener;
  }

  void Function() addConnectionListener(DesktopConnectionCallback listener) {
    _connectionListeners.add(listener);
    return () => _connectionListeners.remove(listener);
  }

  void _notifyConnectionState(DesktopConnectionState state) {
    try {
      _connectionListener?.call(state);
    } catch (_) {}
    for (final listener in List<DesktopConnectionCallback>.from(
      _connectionListeners,
    )) {
      try {
        listener(state);
      } catch (_) {}
    }
  }

  Future<RemoteFileAttachment> attachFile({
    required String sessionId,
    required String name,
    required String dataUrl,
  }) async {
    final gateway = await _connect(sessionId);
    return gateway.client.attachFile(
      sessionId: gateway.sessionId,
      name: name,
      dataUrl: dataUrl,
      sourceChannel: 'hermes_mobile',
      sourceProfile: _documentProfile,
    );
  }

  void Function() addSessionListener(
    String sessionId,
    StreamCallback listener,
  ) {
    final list = _screenSessionListeners.putIfAbsent(sessionId, () => []);
    list.add(listener);
    return () => removeSessionListener(sessionId, listener);
  }

  void removeSessionListener(String sessionId, StreamCallback listener) {
    final list = _screenSessionListeners[sessionId];
    if (list != null) {
      list.remove(listener);
      if (list.isEmpty) _screenSessionListeners.remove(sessionId);
    }
  }

  DesktopActiveTurn? getActiveTurn(String sessionId) => _activeTurns[sessionId];

  Future<void> submitPrompt({
    required String sessionId,
    required String text,
    StreamCallback? onEvent,
  }) async {
    final gateway = await _connect(sessionId);
    final turn = DesktopActiveTurn(
      mobileSessionId: sessionId,
      gatewaySessionId: gateway.sessionId,
      prompt: text,
    );
    _activeTurns[sessionId] = turn;

    void Function()? removeListener;
    if (onEvent != null) {
      removeListener = addSessionListener(sessionId, onEvent);
    }

    try {
      final response = await gateway.client.send('prompt.submit', {
        'session_id': gateway.sessionId,
        'text': text,
      });
      final error = response['error'];
      if (error != null) {
        final rawError = error is Map ? error : const <dynamic, dynamic>{};
        throw JsonRpcError.fromGateway(
          'prompt.submit',
          rawError,
          fallbackMessage: 'Failed to submit prompt',
        );
      }
      await turn.completion.future;
    } on JsonRpcError catch (error) {
      if (error.reason != 'connection_closed' && error.message != 'Timeout') {
        rethrow;
      }
      // The gateway may have accepted the prompt before the acknowledgement
      // disappeared. Keep server ownership and wait for resume; never resend.
      await turn.completion.future;
    } finally {
      removeListener?.call();
      if (identical(_activeTurns[sessionId], turn)) {
        _activeTurns.remove(sessionId);
      }
    }
  }

  /// Resume a session from stock Hermes, then replay any missed sequenced
  /// events. The resume payload remains authoritative whenever replay cannot
  /// prove continuity (truncation, process epoch, or runtime-session change).
  Future<DesktopSessionState> resumeSession(String sessionId) async {
    final previousGatewaySessionId = _gatewaySessionIds[sessionId];
    final lastSeen = _lastSeenSeq[sessionId];
    final expectedEpoch = _replayEpoch;
    final gateway = await _connect(sessionId);
    final client = gateway.client;
    final res =
        gateway.resumeState ??
        await client.resumeSessionState(gateway.sessionId);
    final resumedSessionId = res['session_id']?.toString() ?? gateway.sessionId;
    final runtimeChanged =
        previousGatewaySessionId != null &&
        previousGatewaySessionId != resumedSessionId;
    _gatewaySessionIds[sessionId] = resumedSessionId;
    _boundClients[sessionId] = client;

    var replay = const ReplayEventsResult(truncated: false, count: 0);
    if (lastSeen != null && !runtimeChanged) {
      replay = await client.replayEvents(
        resumedSessionId,
        lastSeen: lastSeen,
        expectedEpoch: expectedEpoch,
      );
    }
    _replayEpoch = client.replayEpoch;

    final isRunning = res['running'] == true;
    final rawInflight = res['inflight'];
    final inflight = rawInflight is Map
        ? Map<String, dynamic>.from(rawInflight)
        : null;
    final rawApproval = res['pending_approval'];
    final pendingApproval = rawApproval is Map
        ? Map<String, dynamic>.from(rawApproval)
        : null;
    final rawClarify = res['pending_clarify'];
    final pendingClarify = rawClarify is Map
        ? Map<String, dynamic>.from(rawClarify)
        : null;

    var messages = const <Map<String, dynamic>>[];
    final rawMessages = res['messages'];
    if (rawMessages is List) {
      messages = rawMessages
          .whereType<Map>()
          .map((message) => Map<String, dynamic>.from(message))
          .toList(growable: false);
    }

    final activeTurn = _activeTurns[sessionId];
    final userText =
        inflight?['user']?.toString() ??
        (isRunning ? activeTurn?.prompt : null);
    final assistantText =
        inflight?['assistant']?.toString() ??
        (isRunning ? activeTurn?.assistantText : null) ??
        '';
    final error = inflight?['error']?.toString();
    if (isRunning && activeTurn == null && userText != null) {
      final restoredTurn = DesktopActiveTurn(
        mobileSessionId: sessionId,
        gatewaySessionId: resumedSessionId,
        prompt: userText,
      );
      restoredTurn.assistantText = assistantText;
      restoredTurn.isStreaming = inflight?['streaming'] == true;
      restoredTurn.pendingApproval = pendingApproval;
      restoredTurn.pendingClarify = pendingClarify;
      _activeTurns[sessionId] = restoredTurn;
    } else if (!isRunning && activeTurn != null) {
      activeTurn
        ..isRunning = false
        ..isStreaming = false
        ..error = error;
      if (!activeTurn.completion.isCompleted) {
        activeTurn.completion.complete();
      }
    }

    return DesktopSessionState(
      sessionId: sessionId,
      isRunning: isRunning,
      inflightUser: userText,
      inflightAssistant: assistantText,
      isStreaming: inflight?['streaming'] == true,
      error: error,
      pendingApproval: pendingApproval,
      pendingClarify: pendingClarify,
      messages: messages,
      replayTruncated: replay.truncated || runtimeChanged,
    );
  }

  /// Receives only durable, session-scoped events that may arrive after a
  /// prompt's terminal event. Active-turn events continue through [submitPrompt]
  /// so they are never delivered twice.
  void setAsyncEventListener(DesktopAsyncEventCallback? listener) {
    _asyncEventListener = listener;
  }

  void Function() addAsyncEventListener(DesktopAsyncEventCallback listener) {
    _asyncEventListeners.add(listener);
    return () => _asyncEventListeners.remove(listener);
  }

  void _notifyAsyncEvent(String mobileSessionId, StreamEvent event) {
    try {
      _asyncEventListener?.call(mobileSessionId, event);
    } catch (_) {}
    for (final listener in List<DesktopAsyncEventCallback>.from(
      _asyncEventListeners,
    )) {
      try {
        listener(mobileSessionId, event);
      } catch (_) {}
    }
  }

  void _installAsyncEventBridge(WsClient client) {
    client.onStreamEvent = (event) {
      final gatewaySessionId =
          event.sessionId ?? event.data['session_id']?.toString();
      String? mobileSessionId;
      if (gatewaySessionId != null && gatewaySessionId.isNotEmpty) {
        for (final entry in _gatewaySessionIds.entries) {
          if (entry.value == gatewaySessionId) {
            mobileSessionId = entry.key;
            break;
          }
        }
        if (mobileSessionId == null &&
            (_activeTurns.containsKey(gatewaySessionId) ||
                _screenSessionListeners.containsKey(gatewaySessionId))) {
          mobileSessionId = gatewaySessionId;
        }
      } else if (_gatewaySessionIds.length == 1) {
        mobileSessionId = _gatewaySessionIds.keys.single;
      }

      if (mobileSessionId != null) {
        if (event.seq case final seq?) {
          final current = _lastSeenSeq[mobileSessionId];
          if (current == null || seq > current) {
            _lastSeenSeq[mobileSessionId] = seq;
          }
        }
        _replayEpoch = client.replayEpoch ?? _replayEpoch;
        final activeTurn = _activeTurns[mobileSessionId];
        if (activeTurn != null) {
          if (event.type == 'message.delta') {
            final token = event.data['text']?.toString() ?? '';
            activeTurn.assistantText += token;
            activeTurn.isStreaming = true;
          } else if (event.type == 'message.interim') {
            activeTurn.assistantText =
                event.data['text']?.toString() ?? activeTurn.assistantText;
            activeTurn.isStreaming = true;
          } else if (event.type == 'approval.request') {
            activeTurn.pendingApproval = event.data;
          } else if (event.type == 'clarify.request') {
            activeTurn.pendingClarify = event.data;
          } else if (event.isComplete) {
            activeTurn.isRunning = false;
            activeTurn.isStreaming = false;
            if (event.type == 'error' || event.type == 'turn.error') {
              activeTurn.error =
                  event.data['message']?.toString() ?? 'Gateway turn failed';
            }
            if (!activeTurn.completion.isCompleted) {
              activeTurn.completion.complete();
            }
          }
        }

        final listeners = _screenSessionListeners[mobileSessionId];
        if (listeners != null) {
          for (final listener in List<StreamCallback>.from(listeners)) {
            try {
              listener(event);
            } catch (_) {}
          }
        }
      }

      if (!_asyncEventTypes.contains(event.type)) return;
      if (mobileSessionId == null) return;
      _notifyAsyncEvent(mobileSessionId, event);
    };
  }

  /// Interrupts the active turn in the Desktop gateway runtime.
  Future<bool> interruptPrompt({required String sessionId}) async {
    final gatewaySessionId = _gatewaySessionIds[sessionId];
    final client = _ws;
    if (gatewaySessionId == null || client == null || !client.isConnected) {
      return false;
    }
    await client.interruptSession(gatewaySessionId);
    return true;
  }

  /// Resolves an approval against the gateway session mapped to this mobile
  /// chat. Approval requests are session-keyed and do not carry a request ID.
  Future<void> respondToApproval({
    required String sessionId,
    required String choice,
  }) async {
    final gatewaySessionId = _gatewaySessionIds[sessionId] ?? sessionId;
    final client = _ws;
    if (client == null || !client.isConnected) {
      throw StateError('The Desktop gateway session is no longer connected');
    }
    await client.respondToApproval(sessionId: gatewaySessionId, choice: choice);
    _activeTurns[sessionId]?.pendingApproval = null;
  }

  Future<void> respondToSudo({
    required String requestId,
    required String password,
  }) async {
    final client = _connectedClient();
    await client.respondToSudo(requestId: requestId, password: password);
  }

  Future<void> respondToSecret({
    required String requestId,
    required String value,
  }) async {
    final client = _connectedClient();
    await client.respondToSecret(requestId: requestId, value: value);
  }

  Future<void> respondToClarify({
    required String requestId,
    required String answer,
  }) async {
    final client = _connectedClient();
    await client.respondToClarify(requestId: requestId, answer: answer);
    for (final turn in _activeTurns.values) {
      if (turn.pendingClarify?['request_id'] == requestId) {
        turn.pendingClarify = null;
      }
    }
  }

  WsClient _connectedClient() {
    final client = _ws;
    if (client == null || !client.isConnected) {
      throw StateError('The Desktop gateway session is no longer connected');
    }
    return client;
  }

  /// The profile-scoped catalog and default shown by Hermes Desktop.  Keeping
  /// these reads on the Dashboard endpoint means Android never guesses model
  /// names or providers from the OpenAI-compatible API.
  Future<Map<String, dynamic>> getModelInfo() => _dashboard.getModelInfo();

  Future<Map<String, dynamic>> getModelOptions() =>
      _dashboard.getModelOptions();

  Future<void> setSessionModel({
    required String sessionId,
    required String provider,
    required String model,
  }) async {
    final gateway = await _connect(sessionId);
    await gateway.client.setSessionModel(
      sessionId: gateway.sessionId,
      provider: provider,
      model: model,
    );
  }

  Future<String> getSessionReasoning(String sessionId) async {
    final gateway = await _connect(sessionId);
    return gateway.client.getSessionReasoning(gateway.sessionId);
  }

  Future<void> setSessionReasoning({
    required String sessionId,
    required String effort,
  }) async {
    final gateway = await _connect(sessionId);
    await gateway.client.setSessionReasoning(
      sessionId: gateway.sessionId,
      effort: effort,
    );
  }

  Future<void> renameSession({
    required String sessionId,
    required String title,
  }) async {
    final gateway = await _connect(sessionId);
    await gateway.client.setSessionTitle(gateway.sessionId, title);
  }

  Future<Map<String, dynamic>> branchSession({
    required String sessionId,
    required String name,
  }) async {
    final gateway = await _connect(sessionId);
    return gateway.client.branchSession(gateway.sessionId, name: name);
  }

  void close() {
    _asyncEventListener = null;
    _connectionListener = null;
    _asyncEventListeners.clear();
    _connectionListeners.clear();
    _screenSessionListeners.clear();
    _activeTurns.clear();
    _sessionConnections.clear();
    _boundClients.clear();
    _lastSeenSeq.clear();
    _replayEpoch = null;
    _ws?.close();
    _ws = null;
    _connecting = null;
    _gatewaySessionIds.clear();
    final turnCoordinatorRegistry = _turnCoordinatorRegistry;
    _turnCoordinatorRegistry = null;
    if (turnCoordinatorRegistry != null) {
      final closing = turnCoordinatorRegistry.closeAll();
      unawaited(closing.then<void>((_) {}, onError: (_, _) {}));
    }
    _dashboard.close();
  }
}

String documentIntakeProfileForConnection(SavedConnection connection) {
  final candidates = <String>[
    connection.gatewayPrefix ?? '',
    Uri.tryParse(connection.desktopGatewayUrl ?? '')?.path ?? '',
  ];
  final segments = candidates
      .expand((value) => value.toLowerCase().split('/'))
      .where((value) => value.isNotEmpty)
      .toSet();
  if (segments.contains('personal')) return 'personal';
  if (segments.contains('pro') || segments.contains('professional')) {
    return 'pro';
  }
  return 'organizator';
}

class _DesktopGatewaySession {
  final WsClient client;
  final String sessionId;
  final Map<String, dynamic>? resumeState;

  const _DesktopGatewaySession(this.client, this.sessionId, {this.resumeState});
}
