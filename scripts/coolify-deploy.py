#!/usr/bin/env python3
"""Deploy Coolify applications or Compose services, verifying completion."""

import argparse
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request

# Compose services deployed by setting KEY to the image tag: image name and
# containers, each mapped to whether it must report a healthy healthcheck.
SERVICES = {
    'RUST_SHA': ('rust', {'thp2-live': False, 'thp2-order': False, 'thp2-derived': False,
                          'thp2-snapshots': False, 'thp2-quotes': False, 'thp2-burns': False,
                          'thp2-repair': False,
                          'token-api': True}),
    'FUNRUN_SHA': ('funrun', {'funrun': True}),
}


def api(method, path, payload=None):
    request = urllib.request.Request(
        os.environ['COOLIFY_URL'].rstrip('/') + '/api/v1' + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={'Authorization': 'Bearer ' + os.environ['COOLIFY_TOKEN'],
                 'User-Agent': 'zyrk-deploy/1.0',
                 'Content-Type': 'application/json'},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        # Identify the failed operation without exposing headers or response bodies.
        error.close()
        raise RuntimeError(f'Coolify request {method} {path} failed: HTTP {error.code}') from None


def containers(service):
    # The SSH key has a forced command on the host (scripts/coolify-service-status.sh):
    # it can only inspect the fixed containers of the service named here.
    result = subprocess.run([
        'ssh', '-F', '/dev/null', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
        '-o', 'StrictHostKeyChecking=yes', '-o', 'IdentitiesOnly=yes',
        '-o', 'UserKnownHostsFile=' + os.environ['COOLIFY_SERVICE_SSH_KNOWN_HOSTS_FILE'],
        '-i', os.environ['COOLIFY_SERVICE_SSH_KEY_FILE'],
        os.environ['COOLIFY_SERVICE_SSH_TARGET'], service,
    ], check=True, capture_output=True, text=True, timeout=30)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def service_ready(current, previous, uuid, sha, key='RUST_SHA'):
    image, health_required = SERVICES[key]
    expected = {'/' + name + '-' + uuid for name in health_required}
    names = {item['name'] for item in current}
    if not names <= expected or len(names) != len(current):
        raise ValueError('SSH verification returned unexpected containers')
    if names != expected:
        return False
    old_ids = {item['id'] for item in previous}
    return all(
        item['id'] not in old_ids
        and item['image'].endswith(f'/token-history-{image}:{sha}')
        and item['status'] == 'running'
        and (item['health'] == 'healthy' or
             (not health_required[item['name'][1:].removesuffix('-' + uuid)]
              and item['health'] == 'none'))
        for item in current
    )


def deploy(kind, uuid, sha, key='RUST_SHA', *, attempts=120, interval=5):
    if not re.fullmatch(r'[a-zA-Z0-9_-]+', uuid):
        raise ValueError('invalid resource uuid')
    if not re.fullmatch(r'[0-9a-f]{7,40}', sha):
        raise ValueError('invalid image sha')
    previous = []
    if kind == 'service':
        if key not in SERVICES:
            raise ValueError('unknown Compose service key')
        service = SERVICES[key][0]
        # Fail before any mutation if the read-only verifier is not configured.
        previous = containers(service)
        service_ready(previous, previous, uuid, sha, key)
        api('PATCH', f'/services/{uuid}/envs', {'key': key, 'value': sha})
    else:
        api('PATCH', f'/applications/{uuid}', {'docker_registry_image_tag': sha})

    response = api('POST', f'/deploy?uuid={uuid}&force=false')
    entries = [entry for entry in response.get('deployments', [])
               if entry.get('resource_uuid') == uuid]
    if len(entries) != 1:
        raise ValueError('Coolify did not acknowledge the requested resource')
    entry = entries[0]
    deployment = entry.get('deployment_uuid')
    if kind == 'application' and not deployment:
        raise ValueError('Coolify did not return an application deployment UUID')
    if kind == 'service' and not entry.get('message', '').startswith('Service '):
        raise ValueError('Coolify did not acknowledge the service start')
    print(f'Deployment requested: {kind} {uuid} -> {sha}', flush=True)
    status = 'pending'
    for attempt in range(attempts):
        if kind == 'application':
            status = api('GET', f'/deployments/{deployment}').get('status', '')
            if status == 'finished':
                print('Application deployment finished', flush=True)
                return
            if status == 'failed' or status.startswith('cancelled'):
                raise RuntimeError(f'Application deployment {status}')
        else:
            try:
                current = containers(service)
            except subprocess.CalledProcessError as error:
                if error.returncode != 1:
                    raise
                # Docker inspect can race container recreation; the initial check passed.
                current = None
            if current is not None and service_ready(current, previous, uuid, sha, key):
                print(f'Service deployed: every container recreated with {sha}', flush=True)
                return
            status = 'container inspection pending' if current is None else json.dumps([
                {field: item[field] for field in ('name', 'image', 'status', 'health')}
                | {'recreated': item['id'] not in {old['id'] for old in previous}}
                for item in current
            ])
        if attempt % 6 == 0:
            print(f'Waiting for {kind}: {status}', flush=True)
        time.sleep(interval)
    raise TimeoutError(f'Deployment not confirmed after {attempts} checks (last observation: {status}). '
                       'For Compose, inspect its Coolify startup logs; old healthy containers do not count as success.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('kind', choices=['application', 'service'])
    parser.add_argument('uuid')
    parser.add_argument('sha')
    parser.add_argument('key', nargs='?', default='RUST_SHA')
    args = parser.parse_args()
    try:
        deploy(args.kind, args.uuid, args.sha, args.key)
    except (ValueError, KeyError, RuntimeError, OSError, urllib.error.URLError,
            subprocess.SubprocessError) as error:
        # Never print response bodies, subprocess output or environment variables.
        parser.exit(1, f'Deployment failed: {error}\n')


if __name__ == '__main__':
    main()
