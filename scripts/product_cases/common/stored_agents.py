"""Closed, local-only records for populated CLI reads. Never create a live agent."""
import json

JOURNEY = 'cli-list-stored-agents'
SERVER_ID = 'srv_rp13bfixture'
# Fixed short IDs are part of the expected CLI bytes, not sampled output.
# Creation order is intentionally different from both ID and update order.
RECORDS = {
    'a000001': (2, 'high', {'team': '一', 'tier': 'core'}),
    'b000002': (4, 'high', {'team': '二', 'tier': 'edge', 'query': 'x=y'}),
    'c000003': (1, 'low', {'team': '二', 'tier': 'core', '': 'bad'}),
    'd000004': (3, 'low', {'team': '一'}),       # background
    'e000005': (5, 'high', {'team': '一'}),      # archived
    'f000006': (6, 'high', {'team': '二'}),      # internal, even with --all
}


def full_id(short):
    return short + '0-0000-4000-8000-000000000000'


def stamp(day):
    return f'2025-01-{day:02}T00:00:00.000Z'


def seed(home, cwd):
    """Use the canonical Unix agent-storage path and upstream JSON encoding."""
    projects = home / 'projects'
    agents = home / 'agents' / '-'.join(cwd.parts[1:])
    projects.mkdir(mode=0o700)
    agents.parent.mkdir(mode=0o700)
    agents.mkdir(mode=0o700)
    common = {'projectId': 'project-fixture', 'displayName': 'work', 'createdAt': stamp(1),
              'updatedAt': stamp(20), 'archivedAt': None}
    # A missing projectKey triggers unrelated asynchronous reconciliation.
    server = home / 'server-id'
    server.write_bytes((SERVER_ID + '\n').encode())
    server.chmod(0o600)
    project = dict(common, kind='non_git', rootPath=str(cwd), projectKey=f'host:{SERVER_ID}:{cwd}')
    space = dict(common, kind='directory', workspaceId='workspace-fixture', cwd=str(cwd))
    files = {projects / 'projects.json': [project], projects / 'workspaces.json': [space]}
    for short, (day, thinking, labels) in RECORDS.items():
        uid = full_id(short)
        files[agents / (uid + '.json')] = {
            'id': uid, 'provider': 'codex', 'cwd': str(cwd), 'workspaceId': space['workspaceId'],
            'createdAt': stamp(day), 'updatedAt': stamp(16 - day), 'title': 'fixture-' + short,
            'labels': labels, 'metadata': {}, 'lastStatus': 'closed', 'resumeOnStartup': False,
            'internal': short == 'f000006', 'background': short == 'd000004',
            'archivedAt': stamp(18) if short == 'e000005' else None,
            'config': {'thinkingOptionId': thinking},
        }
    for path, data in files.items():
        path.write_bytes(json.dumps(data, ensure_ascii=False, indent=2).encode())
        path.chmod(0o600)
    return tuple(files)
