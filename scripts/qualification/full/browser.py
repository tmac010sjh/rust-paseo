"""Install the locked Linux headless shell without Node's ZIP stream reader."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import urllib.request
import zipfile


VERSION = '141.0.7390.37'
REVISION = '1194'
ARCHIVES = {
    'aarch64': ('-arm64', 111286166, '6b963b7651119c81fa51312c1176429d3235bbefb56d5c687730cf44a5b1fdd7'),
    'x86_64': ('', 109380198, 'd745c7210cc88b73c7991a22c9624819960d84bc3de77ac7336d2de841a8c91f'),
}


def verified(stream, size, digest):
    if os.fstat(stream.fileno()).st_size != size:
        return False
    stream.seek(0)
    return hashlib.file_digest(stream, 'sha256').hexdigest() == digest


def install(cache, folder):
    spec = Path(__file__).with_name('node_modules') / 'playwright-core/browsers.json'
    shell, = [b for b in json.loads(spec.read_bytes())['browsers'] if b['name'] == 'chromium-headless-shell']
    if (shell['revision'], shell['browserVersion']) != (REVISION, VERSION):
        raise ValueError('browser_revision_drift')
    suffix, size, digest = ARCHIVES[os.uname().machine]
    url = ('https://cdn.playwright.dev/dbazure/download/playwright/builds/chromium/'
           f'{REVISION}/chromium-headless-shell-linux{suffix}.zip')
    cache.mkdir(parents=True, exist_ok=True)
    archive = cache / (digest + '.zip')
    if not archive.exists():
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            partial = Path(tmp) / 'download'
            with urllib.request.urlopen(url, timeout=60) as response, partial.open('x+b') as out:
                while chunk := response.read(1024 * 1024):
                    if out.tell() + len(chunk) > size:
                        raise ValueError('browser_download_size')
                    out.write(chunk)
                out.flush()
                if not verified(out, size, digest):
                    raise ValueError('browser_download_digest')
            os.replace(partial, archive)
    # Check the same open file used for extraction, including on cache hits.
    if archive.is_symlink() or not archive.is_file():
        raise ValueError('browser_cache_type')
    with archive.open('rb') as stream:
        if not verified(stream, size, digest):
            raise ValueError('browser_cache_digest')
        folder.mkdir(mode=0o700)
        with zipfile.ZipFile(stream) as source:
            for item in source.infolist():
                path = Path(item.filename)
                if path.parent != Path('chrome-linux') or item.is_dir():
                    if item.filename == 'chrome-linux/':
                        continue
                    raise ValueError('browser_member')
                target = folder / path.name
                with source.open(item) as src, target.open('xb') as dst:
                    shutil.copyfileobj(src, dst)
        (folder / 'headless_shell').chmod(0o500)


if __name__ == '__main__':
    install(*map(Path, sys.argv[1:]))
