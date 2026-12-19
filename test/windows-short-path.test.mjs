import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import {
  mkdirSync, mkdtempSync, readdirSync, readFileSync, readlinkSync, realpathSync, rmSync, statSync, symlinkSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve, toNamespacedPath } from 'node:path';
import test from 'node:test';
import { buildWindowsCmdBatchContent, isPrivateWindowsDacl, resolveWindowsLauncherDir } from '../packages/core/src/quota.mjs';

const windowsOnly = { skip: process.platform !== 'win32' };
const safePath = /^[A-Za-z0-9_.:~\\-]+$/;

test('Windows prefers and reuses an 8.3 launcher path for a spaced Unicode home', windowsOnly, (t) => {
  const root = mkdtempSync(join(tmpdir(), 'agyf-83-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const home = join(root, 'Author Software 我');
  const primary = join(home, '.config', 'agy-family', 'bin');
  mkdirSync(primary, { recursive: true });

  // Probe the volume independently of the launcher, without passing the Unicode path through cmd's arguments.
  const short = execFileSync('cmd.exe', ['/d', '/v:off', '/u', '/c', 'for %I in (.) do @echo %~fsI'], {
    cwd: primary, windowsVerbatimArguments: true, encoding: 'utf16le', windowsHide: true, timeout: 5000,
  }).trim();
  if (short.includes('Author Software 我')) return t.skip('8.3 names are disabled on the test volume');
  assert.match(short, /~/);
  assert.match(short, safePath);

  const env = { ...process.env, ProgramData: root, AGY_WIN_LAUNCHER_FALLBACK_ROOT: root };
  const dir = resolveWindowsLauncherDir({ home, env });
  assert.equal(dir.toLowerCase(), short.toLowerCase());
  assert.equal(realpathSync.native(dir).toLowerCase(), realpathSync.native(primary).toLowerCase());
  const metaFile = join(dirname(primary), 'win-launcher.json');
  assert.deepEqual(JSON.parse(readFileSync(metaFile, 'utf8')), { kind: 'short83', dir });
  const cached = statSync(metaFile, { bigint: true }).ino;
  assert.equal(resolveWindowsLauncherDir({ home, env }), dir);
  assert.equal(statSync(metaFile, { bigint: true }).ino, cached, 'cache hit must not replace the metadata file');

  const runtime = join(primary, '运行时');
  mkdirSync(runtime);
  writeFileSync(join(runtime, 'node.exe'), '');
  const junction = join(dir, 'node-rt');
  symlinkSync(runtime, junction, 'junction');
  const originalTarget = readlinkSync(junction);
  const batch = buildWindowsCmdBatchContent(join(dir, '运行时', 'node.exe'), '0', { launcherDir: dir });
  assert.ok(batch.includes(join(junction, 'node.exe')));
  assert.equal(readlinkSync(junction), originalTarget, 'an equivalent short path must not rebuild node-rt');
});

test('Windows Tier 2 reuses private launchers and replaces an Everyone-writable cache', windowsOnly, (t) => {
  // Use gitignored data/ under cwd so even a Unicode checkout has a safe fallback path, isolated from TEMP's ACL.
  mkdirSync('data', { recursive: true });
  const root = mkdtempSync(join('data', 'agyf-tier2-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const home = toNamespacedPath(join(root, 'Author Software 我'));
  const fallbackRoot = join(root, 'fallback');
  const isolatedTemp = resolve(root, 'temp');
  mkdirSync(isolatedTemp, { recursive: true });
  const env = { ...process.env, AGY_WIN_LAUNCHER_FALLBACK_ROOT: fallbackRoot, TEMP: isolatedTemp, TMP: isolatedTemp };
  const metaFile = join(home, '.config', 'agy-family', 'win-launcher.json');
  const resolveDir = () => resolveWindowsLauncherDir({ home, env });
  const icacls = (...args) => execFileSync('icacls.exe', args, { windowsHide: true, timeout: 5000 });

  const dir = resolveDir();
  assert.match(dir, safePath);
  assert.equal(dirname(dir), fallbackRoot);
  assert.ok(statSync(dir).isDirectory());
  const meta = JSON.parse(readFileSync(metaFile, 'utf8'));
  assert.equal(meta.kind, 'programdata');
  assert.equal(meta.dir, dir);
  assert.equal(resolveDir(), dir);
  icacls(dir, '/grant:r', '*S-1-15-3-1:(OI)(CI)(RX)');
  assert.equal(resolveDir(), dir, 'a read-only AppContainer capability must not invalidate the cache');

  const forged = join(fallbackRoot, 'forged');
  mkdirSync(forged);
  // Drop any explicit capability ACEs added at creation before installing exactly two grants.
  icacls(forged, '/reset');
  icacls(forged, '/inheritance:r', '/grant:r', '*S-1-1-0:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F');
  const aclFile = join(root, 'forged.acl');
  icacls(forged, '/save', aclFile);
  const sddl = readFileSync(aclFile, 'utf16le').split(/\r?\n/).find(line => line.startsWith('D:'));
  assert.match(sddl, /^D:P[^()]*\(/);
  assert.deepEqual(sddl.match(/\([^)]+\)/g).sort(), ['(A;OICI;FA;;;BA)', '(A;OICI;FA;;;WD)']);
  writeFileSync(metaFile, JSON.stringify({ ...meta, dir: forged }));

  function assertReplaced(unsafe, reason) {
    const replacement = resolveDir();
    assert.notEqual(replacement, unsafe, reason);
    assert.notEqual(replacement, dir);
    assert.match(replacement, safePath);
    assert.equal(dirname(replacement), fallbackRoot);
    assert.ok(statSync(replacement).isDirectory());
    assert.deepEqual(JSON.parse(readFileSync(metaFile, 'utf8')), { ...meta, dir: replacement });
    assert.equal(resolveDir(), replacement);
    return replacement;
  }

  const privateDir = assertReplaced(forged, 'two explicit grants to Everyone and Administrators are unsafe');
  icacls(privateDir, '/grant:r', '*S-1-1-0:(OI)(CI)F');
  const nextDir = assertReplaced(privateDir, 'Everyone is unsafe even alongside a full-control user grant');
  icacls(nextDir, '/grant:r', `*${meta.sid}:(OI)(CI)M`);
  const afterModifyDir = assertReplaced(nextDir, 'modify access for the current user is insufficient');
  icacls(afterModifyDir, '/grant:r', '*S-1-15-3-1:(OI)(CI)F');
  assertReplaced(afterModifyDir, 'writable AppContainer capability grant is unsafe');
  assert.deepEqual(readdirSync(isolatedTemp), [], 'ACL verification must not touch TEMP');

  // Prove in a fresh child process whose os.tmpdir() points to a regular file (unusable TEMP/TMP)
  // that Tier 2 still creates and reuses a private launcher directory without touching os.tmpdir().
  const blockedTempFile = resolve(root, 'temp-is-a-file');
  writeFileSync(blockedTempFile, 'blocked');
  const subHome = toNamespacedPath(join(root, 'Child Home 我'));
  const subFallback = join(root, 'child-fallback');
  const childEnv = Object.fromEntries(
    Object.entries(process.env).filter(([k]) => !/^(?:temp|tmp)$/i.test(k)),
  );
  childEnv.TEMP = blockedTempFile;
  childEnv.TMP = blockedTempFile;
  childEnv.AGY_WIN_LAUNCHER_FALLBACK_ROOT = subFallback;
  childEnv.AGYF_SUB_HOME = subHome;
  const childRes = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `import assert from 'node:assert/strict';
       import { tmpdir } from 'node:os';
       import { resolveWindowsLauncherDir } from './packages/core/src/quota.mjs';
       assert.equal(tmpdir(), process.env.TEMP);
       const first = resolveWindowsLauncherDir({ home: process.env.AGYF_SUB_HOME, env: process.env });
       assert.ok(first, 'must create Tier-2 launcher even when os.tmpdir() is unusable');
       const second = resolveWindowsLauncherDir({ home: process.env.AGYF_SUB_HOME, env: process.env });
       assert.equal(second, first, 'must reuse cached Tier-2 launcher when os.tmpdir() is unusable');`,
    ],
    { encoding: 'utf8', env: childEnv, timeout: 15_000 },
  );
  assert.equal(childRes.status, 0, childRes.stderr || childRes.stdout);
});

test('isPrivateWindowsDacl honors full Get-Acl SDDL, built-in Administrator LA alias, and rejects Deny or non-admin LA', () => {
  const adminSid = 'S-1-5-21-100-200-300-500';
  const normalSid = 'S-1-5-21-100-200-300-1002';
  assert.equal(isPrivateWindowsDacl('D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;LA)', adminSid), true);
  assert.equal(
    isPrivateWindowsDacl(
      `O:${normalSid}G:${normalSid}D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;${normalSid})S:(AU;FA;FA;;;WD)`,
      normalSid,
    ),
    true,
  );
  assert.equal(
    isPrivateWindowsDacl(
      `D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;${normalSid})D:P(A;OICI;FA;;;WD)`,
      normalSid,
    ),
    false,
  );
  assert.equal(isPrivateWindowsDacl('D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;LA)', normalSid), false);
  assert.equal(
    isPrivateWindowsDacl(`D:PAI(D;;FA;;;${normalSid})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;${normalSid})`, normalSid),
    false,
  );
});
