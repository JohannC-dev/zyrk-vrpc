#!/usr/bin/env python3
"""Exercise deployment completion against Coolify-shaped HTTP responses."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
sys.dont_write_bytecode = True
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('deploy', Path(__file__).with_name('coolify-deploy.py'))
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)
UUID = 'resource123'
SHA = 'a' * 40


def snapshot(tag=SHA, generation='new', health='healthy'):
    return [dict(name=f'/{name}-{UUID}', id=f'{name}-{generation}',
                 image=f'ghcr.io/johannc-dev/token-history-rust:{tag}',
                 status='running', health=health if name == 'token-api' else 'none')
            for name in ('thp2-live', 'thp2-order', 'thp2-derived', 'thp2-snapshots', 'thp2-quotes', 'thp2-burns', 'thp2-repair', 'token-api')]


def funrun_snapshot(tag=SHA, generation='new', health='healthy'):
    return [dict(name=f'/funrun-{UUID}', id=f'funrun-{generation}',
                 image=f'ghcr.io/johannc-dev/token-history-funrun:{tag}',
                 status='running', health=health)]


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.http_error = None
        self.reply = {'deployments': [{'resource_uuid': UUID,
                                      'message': 'Service rust started. It could take a while, be patient.'}]}
        self.states = iter(['running:healthy'] * 10)
        case = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def respond(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
                case.requests.append((self.command, self.path, json.loads(body) if body else None))
                if self.headers.get('User-Agent', '').startswith('Python-urllib/') or case.http_error:
                    self.send_response(case.http_error or 403)
                    self.end_headers()
                    self.wfile.write(b'private response body must not appear in diagnostics')
                    return
                if self.command == 'POST':
                    response = case.reply
                elif self.command == 'GET':
                    response = {'status': next(case.states)}
                else:
                    response = {}
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(response).encode())

            do_GET = do_POST = do_PATCH = respond

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        # serve_forever polls for shutdown every 0.5 s by default: 0.5 s per test.
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={'poll_interval': 0.01}, daemon=True)
        self.thread.start()
        self.env = patch.dict(os.environ, COOLIFY_URL=f'http://127.0.0.1:{self.server.server_port}',
                              COOLIFY_TOKEN='fixture')
        self.env.start()
        self.addCleanup(self.env.stop)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def run_service(self, observations, key='RUST_SHA'):
        with patch.object(deploy, 'containers', side_effect=observations) as probe:
            deploy.deploy('service', UUID, SHA, key, attempts=3, interval=0)
            self.assertEqual({call.args for call in probe.call_args_list},
                             {(deploy.SERVICES[key][0],)})
            return probe.call_count

    def test_client_passes_filter_rejecting_default_python_user_agent(self):
        self.assertEqual(deploy.api('PATCH', f'/services/{UUID}/envs', {'key': 'RUST_SHA', 'value': SHA}), {})

    def test_http_failure_identifies_operation_without_exposing_response(self):
        self.http_error = 403
        with self.assertRaises(RuntimeError) as error:
            self.run_service([snapshot(generation='old')])
        self.assertEqual(str(error.exception), f'Coolify request PATCH /services/{UUID}/envs failed: HTTP 403')
        self.assertEqual(len(self.requests), 1)

    def test_compose_without_deployment_uuid_waits_for_new_healthy_containers(self):
        old = snapshot('b' * 40, 'old')
        self.states = iter(['running:healthy', 'starting:unhealthy', 'running:healthy'])
        self.assertEqual(self.run_service([old, old, snapshot(health='starting'), snapshot()]), 4)
        self.assertEqual(self.requests[0], ('PATCH', f'/api/v1/services/{UUID}/envs',
                                           {'key': 'RUST_SHA', 'value': SHA}))
        self.assertFalse(any('/deployments/' in path for _, path, _ in self.requests))

    def test_missing_containers_can_be_recovered(self):
        self.assertEqual(self.run_service([[], [], snapshot()]), 3)

    def test_live_without_healthcheck_does_not_wait_for_aggregate_healthy(self):
        self.states = iter(['running:unknown'] * 3)
        self.assertEqual(self.run_service([snapshot(generation='old')] + [snapshot()] * 3), 2)

    def test_order_service_without_healthcheck_is_required(self):
        # A host forced command not yet listing thp2-order never shows it:
        # the deployment cannot be confirmed (update the host script first).
        old_host = [c for c in snapshot() if c['name'] != f'/thp2-order-{UUID}']
        with self.assertRaises(TimeoutError):
            self.run_service([old_host] * 4)
        stopped = snapshot()
        stopped[1]['status'] = 'exited'
        with self.assertRaises(TimeoutError):
            self.run_service([snapshot(generation='old')] + [stopped] * 3)

    def test_derived_service_without_healthcheck_is_required(self):
        # Same for thp2-derived: the host script must list it first.
        old_host = [c for c in snapshot() if c['name'] != f'/thp2-derived-{UUID}']
        with self.assertRaises(TimeoutError):
            self.run_service([old_host] * 4)

    def test_api_without_healthcheck_does_not_count_as_ready(self):
        with self.assertRaises(TimeoutError):
            self.run_service([snapshot(generation='old')] + [snapshot(health='none')] * 3)

    def test_old_healthy_containers_never_count_as_deployed(self):
        old = snapshot('b' * 40, 'old')
        with self.assertRaises(TimeoutError):
            self.run_service([old] * 4)

    def test_redeploy_same_sha_still_requires_recreation(self):
        old = snapshot(generation='old')
        self.assertEqual(self.run_service([old, old, snapshot()]), 3)

    def test_partial_replacement_does_not_succeed(self):
        old = snapshot('b' * 40, 'old')
        partial = [snapshot()[0], old[1]]
        with self.assertRaises(TimeoutError):
            self.run_service([old, partial, partial, partial])

    def test_unhealthy_api_does_not_succeed(self):
        with self.assertRaises(TimeoutError):
            self.run_service([snapshot(generation='old')] + [snapshot(health='unhealthy')] * 3)

    def test_wrong_host_fails_before_mutation(self):
        wrong = snapshot()
        wrong[0]['name'] = '/unrelated'
        with self.assertRaises(ValueError):
            self.run_service([wrong])
        self.assertEqual(self.requests, [])

    def test_missing_verifier_fails_before_mutation(self):
        with self.assertRaises(KeyError):
            self.run_service([KeyError('COOLIFY_SERVICE_SSH_KEY_FILE')])
        self.assertEqual(self.requests, [])

    def test_inspect_can_race_container_recreation(self):
        self.assertEqual(self.run_service([snapshot(generation='old'),
                                          subprocess.CalledProcessError(1, 'ssh'), snapshot()]), 3)

    def test_ssh_auth_failure_is_not_retried(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_service([snapshot(generation='old'), subprocess.CalledProcessError(255, 'ssh')])

    def test_service_authorization_error_is_not_success(self):
        self.reply['deployments'][0]['message'] = 'Unauthorized to deploy this service.'
        with self.assertRaises(ValueError):
            self.run_service([snapshot(generation='old')])

    def test_wrong_resource_response_fails(self):
        self.reply['deployments'][0]['resource_uuid'] = 'unrelated'
        with self.assertRaises(ValueError):
            self.run_service([snapshot(generation='old')])

    def test_funrun_waits_for_its_new_healthy_container(self):
        old = funrun_snapshot('b' * 40, 'old')
        self.assertEqual(self.run_service([old, old, funrun_snapshot(health='starting'),
                                           funrun_snapshot()], 'FUNRUN_SHA'), 4)
        self.assertEqual(self.requests[0], ('PATCH', f'/api/v1/services/{UUID}/envs',
                                           {'key': 'FUNRUN_SHA', 'value': SHA}))

    def test_funrun_without_healthcheck_does_not_count_as_ready(self):
        with self.assertRaises(TimeoutError):
            self.run_service([funrun_snapshot(generation='old')] + [funrun_snapshot(health='none')] * 3,
                             'FUNRUN_SHA')

    def test_funrun_rust_image_does_not_count(self):
        wrong = funrun_snapshot()
        wrong[0]['image'] = f'ghcr.io/johannc-dev/token-history-rust:{SHA}'
        with self.assertRaises(TimeoutError):
            self.run_service([funrun_snapshot(generation='old')] + [wrong] * 3, 'FUNRUN_SHA')

    def test_funrun_verifier_rejects_rust_containers(self):
        with self.assertRaises(ValueError):
            self.run_service([snapshot()], 'FUNRUN_SHA')
        self.assertEqual(self.requests, [])

    def test_unknown_service_key_fails_before_mutation(self):
        with patch.object(deploy, 'containers', side_effect=AssertionError('no SSH')):
            with self.assertRaisesRegex(ValueError, 'unknown Compose service'):
                deploy.deploy('service', UUID, SHA, 'FUNCTIONS_SHA', attempts=3, interval=0)
        self.assertEqual(self.requests, [])

    def test_verifier_names_the_service_to_inspect(self):
        result = subprocess.CompletedProcess([], 0, stdout=json.dumps(funrun_snapshot()[0]) + '\n')
        with patch.dict(os.environ, COOLIFY_SERVICE_SSH_TARGET='ci@host',
                        COOLIFY_SERVICE_SSH_KEY_FILE='/key', COOLIFY_SERVICE_SSH_KNOWN_HOSTS_FILE='/hosts'), \
                patch.object(deploy.subprocess, 'run', return_value=result) as run:
            self.assertEqual(deploy.containers('funrun'), funrun_snapshot())
        self.assertEqual(run.call_args.args[0][-2:], ['ci@host', 'funrun'])

    def application(self, states):
        self.reply['deployments'][0]['deployment_uuid'] = 'deployment123'
        self.states = iter(states)
        with patch.object(deploy, 'containers', side_effect=AssertionError('no SSH for applications')):
            deploy.deploy('application', UUID, SHA, attempts=3, interval=0)

    def test_application_waits_for_deployment_uuid(self):
        self.application(['queued', 'in_progress', 'finished'])
        self.assertEqual(self.requests[0], ('PATCH', f'/api/v1/applications/{UUID}',
                                           {'docker_registry_image_tag': SHA}))
        self.assertEqual(self.requests[-1][1], '/api/v1/deployments/deployment123')

    def test_application_failure_stops_deployment(self):
        with self.assertRaisesRegex(RuntimeError, 'failed'):
            self.application(['failed'])

    def test_application_cancellation_stops_deployment(self):
        with self.assertRaisesRegex(RuntimeError, 'cancelled'):
            self.application(['cancelled-by-user'])

    def test_application_timeout_is_not_success(self):
        with self.assertRaises(TimeoutError):
            self.application(['queued'] * 3)

    def test_application_missing_uuid_fails(self):
        with self.assertRaisesRegex(ValueError, 'deployment UUID'):
            deploy.deploy('application', UUID, SHA, attempts=3, interval=0)


if __name__ == '__main__':
    unittest.main()
