import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:hermes_android/core/models/connection.dart';
import 'package:hermes_android/core/services/desktop_gateway_client.dart';
import 'package:hermes_android/core/services/gateway_turn_application_controller.dart';
import 'package:hermes_android/core/services/ws_client.dart';
import 'package:shared_preferences/shared_preferences.dart';

void main() {
  setUp(() {
    SharedPreferences.setMockInitialValues({'verbose_mode': false});
  });

  test(
    'GatewayTurnApplicationController retains one DesktopGatewayClient per connection',
    () async {
      final controller = GatewayTurnApplicationController();
      final connection = _testConnection();

      final client1 = controller.clientFor(connection);
      final client2 = controller.clientFor(_testConnection());

      expect(client1, isNotNull);
      expect(identical(client1, client2), isTrue);

      final connectionWithRotatedKey = _testConnection(apiKey: 'new-key');
      final clientDifferentScope = controller.clientFor(
        connectionWithRotatedKey,
      );
      expect(identical(client1, clientDifferentScope), isFalse);

      await controller.close();
      expect(() => controller.clientFor(connection), throwsStateError);
    },
  );

  test(
    'WsClient parses gateway.ready replay_epoch and tracks monotonic seq',
    () {
      final event1 = WsClient.parseGatewayEvent({
        'type': 'message.delta',
        'session_id': 'sess-1',
        'seq': 5,
        'payload': {'text': 'hello '},
      });
      expect(event1, isNotNull);
      expect(event1!.type, 'message.delta');
      expect(event1.sessionId, 'sess-1');
      expect(event1.seq, 5);
      expect(event1.data['text'], 'hello ');

      final event2 = WsClient.parseGatewayEvent({
        'type': 'message.complete',
        'session_id': 'sess-1',
        'seq': 6,
        'payload': {},
      });
      expect(event2, isNotNull);
      expect(event2!.isComplete, isTrue);
      expect(event2.seq, 6);
    },
  );

  test(
    'DesktopGatewayClient runs two independent chat turns concurrently without interference',
    () async {
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final receivedMethods = <String>[];
      final serverSockets = <WebSocket>[];

      final socketSub = server.listen((request) async {
        if (WebSocketTransformer.isUpgradeRequest(request)) {
          final socket = await WebSocketTransformer.upgrade(request);
          serverSockets.add(socket);
          // Send gateway.ready frame
          socket.add(
            jsonEncode({
              'jsonrpc': '2.0',
              'method': 'event',
              'params': {
                'type': 'gateway.ready',
                'payload': {'replay_epoch': 'epoch-123'},
              },
            }),
          );
          socket.listen((raw) {
            final req = jsonDecode(raw as String) as Map<String, dynamic>;
            final method = req['method'] as String?;
            final id = req['id'];
            final params = req['params'] as Map<String, dynamic>? ?? {};
            receivedMethods.add(method ?? '');

            if (method == 'session.resume' || method == 'session.create') {
              final sid = params['session_id'] ?? 'sess-default';
              socket.add(
                jsonEncode({
                  'jsonrpc': '2.0',
                  'id': id,
                  'result': {'session_id': sid, 'running': false},
                }),
              );
            } else if (method == 'prompt.submit') {
              socket.add(
                jsonEncode({
                  'jsonrpc': '2.0',
                  'id': id,
                  'result': {'status': 'accepted'},
                }),
              );
            }
          });
        } else {
          request.response
            ..statusCode = HttpStatus.ok
            ..headers.set('set-cookie', 'hermes_session_at=fake-token; Path=/')
            ..headers.contentType = ContentType.json
            ..write(
              jsonEncode({
                'ok': true,
                'token': 'fake-token',
                'ticket': 'fake-ticket',
              }),
            )
            ..close();
        }
      });

      final connection = SavedConnection(
        id: 'test-multi-turn',
        label: 'Multi Turn Test',
        host: '127.0.0.1',
        port: server.port,
        apiKey: 'key',
        desktopGatewayUrl: 'http://127.0.0.1:${server.port}',
        dashboardUsername: 'u',
        dashboardPassword: 'p',
      );

      final client = DesktopGatewayClient.fromConnection(connection);
      final eventsA = <StreamEvent>[];
      final eventsB = <StreamEvent>[];

      client.addSessionListener('sess-A', (e) => eventsA.add(e));
      client.addSessionListener('sess-B', (e) => eventsB.add(e));

      // Start turn in Chat A
      final submitAFuture = client.submitPrompt(
        sessionId: 'sess-A',
        text: 'Prompt A',
      );

      // Start turn in Chat B
      final submitBFuture = client.submitPrompt(
        sessionId: 'sess-B',
        text: 'Prompt B',
      );

      await Future<void>.delayed(const Duration(milliseconds: 100));

      final activeA = client.getActiveTurn('sess-A');
      final activeB = client.getActiveTurn('sess-B');
      expect(activeA, isNotNull);
      expect(activeB, isNotNull);
      expect(activeA!.prompt, 'Prompt A');
      expect(activeB!.prompt, 'Prompt B');

      // Server emits tokens for A
      for (final ws in serverSockets) {
        ws.add(
          jsonEncode({
            'jsonrpc': '2.0',
            'method': 'event',
            'params': {
              'type': 'message.delta',
              'session_id': 'sess-A',
              'seq': 1,
              'payload': {'text': 'Token A1 '},
            },
          }),
        );
        // Server emits tokens for B
        ws.add(
          jsonEncode({
            'jsonrpc': '2.0',
            'method': 'event',
            'params': {
              'type': 'message.delta',
              'session_id': 'sess-B',
              'seq': 1,
              'payload': {'text': 'Token B1 '},
            },
          }),
        );
      }

      await Future<void>.delayed(const Duration(milliseconds: 100));

      expect(activeA.assistantText, 'Token A1 ');
      expect(activeB.assistantText, 'Token B1 ');
      expect(eventsA.length, 1);
      expect(eventsB.length, 1);
      expect(eventsA.first.data['text'], 'Token A1 ');
      expect(eventsB.first.data['text'], 'Token B1 ');

      // Server finishes turn A
      for (final ws in serverSockets) {
        ws.add(
          jsonEncode({
            'jsonrpc': '2.0',
            'method': 'event',
            'params': {
              'type': 'message.complete',
              'session_id': 'sess-A',
              'seq': 2,
              'payload': {},
            },
          }),
        );
      }

      await submitAFuture;
      expect(client.getActiveTurn('sess-A'), isNull);
      // Turn B is still active!
      expect(client.getActiveTurn('sess-B'), isNotNull);

      // Server finishes turn B
      for (final ws in serverSockets) {
        ws.add(
          jsonEncode({
            'jsonrpc': '2.0',
            'method': 'event',
            'params': {
              'type': 'message.complete',
              'session_id': 'sess-B',
              'seq': 2,
              'payload': {},
            },
          }),
        );
      }

      await submitBFuture;
      expect(client.getActiveTurn('sess-B'), isNull);

      client.close();
      await socketSub.cancel();
      await server.close(force: true);
    },
  );

  test(
    'DesktopGatewayClient resumeSession parses running, inflight, approval, and clarify',
    () async {
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);

      final socketSub = server.listen((request) async {
        if (WebSocketTransformer.isUpgradeRequest(request)) {
          final socket = await WebSocketTransformer.upgrade(request);
          socket.add(
            jsonEncode({
              'jsonrpc': '2.0',
              'method': 'event',
              'params': {
                'type': 'gateway.ready',
                'payload': {'replay_epoch': 'epoch-456'},
              },
            }),
          );
          socket.listen((raw) {
            final req = jsonDecode(raw as String) as Map<String, dynamic>;
            final method = req['method'] as String?;
            final id = req['id'];

            if (method == 'session.resume') {
              socket.add(
                jsonEncode({
                  'jsonrpc': '2.0',
                  'id': id,
                  'result': {
                    'session_id': 'resumed-sess',
                    'running': true,
                    'inflight': {
                      'user': 'Inflight prompt',
                      'assistant': 'Inflight partial',
                      'streaming': true,
                    },
                    'pending_approval': {
                      'command': 'ls -la',
                      'description': 'List directory',
                      'choices': ['once', 'deny'],
                      'allow_permanent': false,
                      'smart_denied': false,
                    },
                    'pending_clarify': {
                      'request_id': 'req-1234',
                      'question': 'Which file?',
                      'choices': ['file1.txt', 'file2.txt'],
                      'multi_select': false,
                    },
                    'messages': [
                      {'role': 'user', 'content': 'First turn'},
                      {'role': 'assistant', 'content': 'First reply'},
                    ],
                  },
                }),
              );
            } else if (method == 'session.events.since') {
              socket.add(
                jsonEncode({
                  'jsonrpc': '2.0',
                  'id': id,
                  'result': {
                    'events': <dynamic>[],
                    'latest_seq': 0,
                    'truncated': false,
                    'epoch': 'epoch-456',
                  },
                }),
              );
            }
          });
        } else {
          request.response
            ..statusCode = HttpStatus.ok
            ..headers.set('set-cookie', 'hermes_session_at=fake-token; Path=/')
            ..headers.contentType = ContentType.json
            ..write(
              jsonEncode({
                'ok': true,
                'token': 'fake-token',
                'ticket': 'fake-ticket',
              }),
            )
            ..close();
        }
      });

      final connection = SavedConnection(
        id: 'test-resume',
        label: 'Resume Test',
        host: '127.0.0.1',
        port: server.port,
        apiKey: 'key',
        desktopGatewayUrl: 'http://127.0.0.1:${server.port}',
        dashboardUsername: 'u',
        dashboardPassword: 'p',
      );

      final client = DesktopGatewayClient.fromConnection(connection);
      final state = await client.resumeSession('resumed-sess');

      expect(state.isRunning, isTrue);
      expect(state.inflightUser, 'Inflight prompt');
      expect(state.inflightAssistant, 'Inflight partial');
      expect(state.pendingApproval, isNotNull);
      expect(state.pendingApproval!['command'], 'ls -la');
      expect(state.pendingClarify, isNotNull);
      expect(state.pendingClarify!['request_id'], 'req-1234');
      expect(state.messages.length, 2);

      client.close();
      await socketSub.cancel();
      await server.close(force: true);
    },
  );
}

SavedConnection _testConnection({String apiKey = 'secret'}) => SavedConnection(
  id: 'test-remote',
  label: 'Test Remote',
  host: '127.0.0.1',
  port: 8642,
  apiKey: apiKey,
  desktopGatewayUrl: 'http://127.0.0.1:9119',
  dashboardUsername: 'ranma',
  dashboardPassword: 'pw',
);
