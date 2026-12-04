import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest

HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(HERE))
import monitor_release_reference as r

class ReferenceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='monitor-reference-');self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve();self.backup=self.root/'backup';self.backup.mkdir()
        self.stage=self.root/'stage';self.stage.mkdir();self.stores=('/data/main.db','/data/facts.db');self.events=[]
        def write(path,text):
            with path.open('x') as stream:stream.write(text)
        self.c=types.SimpleNamespace(STORES=self.stores,STAGE=self.stage,NEW_REV='a'*40,
            write_new=write,emit=lambda name,**kw:self.events.append((name,kw)))
        self.old=self.snapshot('old','old-plan');self.new=self.snapshot('new','new-plan')
        key=hashlib.sha256(('main-facts\0'+'\0'.join(self.stores)).encode()).hexdigest()[:32]
        self.pointer=self.backup/('.pre-migration-plan-'+key+'.json');self.pointer.write_bytes(self.old)
    def snapshot(self,label,plan):
        directory=self.backup/('pre-migrate-'+label);directory.mkdir();members=[]
        for role,source,name in [('main','main.db','monitor.db'),('facts','facts.db','usage-facts.db')]:
            path=directory/name
            with sqlite3.connect(path) as db:db.execute('CREATE TABLE marker(v TEXT)');db.execute('INSERT INTO marker VALUES (?)',(label,))
            members.append({'role':role,'present':True,'source_file':source,'snapshot_file':name,'size_bytes':path.stat().st_size})
        manifest=json.dumps({'format_version':1,'migration_plan':plan,'stores':members}).encode()
        (directory/'manifest.json').write_bytes(manifest);digest=hashlib.sha256(manifest).hexdigest()
        (directory/'READY').write_text('sha256:'+digest+'\n')
        return json.dumps({'format_version':1,'migration_plan':plan,'snapshot_dir':directory.name,'manifest_sha256':digest}).encode()
    def create(self):return r.RollbackReference(self.c,{'/backup':self.backup})
    def db_hashes(self):return {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in self.backup.glob('*/*.db')}
    def test_restore_old_pointer_only_and_preserve_candidate_proof(self):
        hashes=self.db_hashes();ref=self.create();ref.retain();self.pointer.write_bytes(self.new);ref.restore()
        self.assertEqual(self.pointer.read_bytes(),self.old)
        self.assertEqual((self.stage/'candidate-migration-reference.json').read_bytes(),self.new)
        self.assertEqual(hashes,self.db_hashes())
        self.assertEqual(ref.pin.read_bytes(),self.old)
        self.assertTrue(ref.pin.name.startswith('.pre-migration-plan-') and ref.pin.name.endswith('.json'))
    def test_early_failure_does_not_rewrite_pointer(self):
        ref=self.create();ref.retain();before=self.pointer.stat();ref.restore();after=self.pointer.stat()
        self.assertEqual(before.st_ino,after.st_ino);self.assertEqual(before.st_mtime_ns,after.st_mtime_ns)
    def test_restore_is_idempotent(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new);ref.restore();ref.restore()
        self.assertEqual(self.pointer.read_bytes(),self.old)
    def test_manual_rollback_loads_retained_old_reference(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new)
        saved=r.RollbackReference(self.c,{'/backup':self.backup},saved=True);saved.restore()
        self.assertEqual(self.pointer.read_bytes(),self.old)
    def test_bad_old_manifest_refuses_before_replacing_candidate(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new)
        (self.backup/'pre-migrate-old/READY').write_text('corrupt')
        with self.assertRaisesRegex(ValueError,'READY'):ref.restore()
        self.assertEqual(self.pointer.read_bytes(),self.new)
    def test_tampered_pin_is_rejected(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new);ref.pin.write_bytes(self.new)
        with self.assertRaisesRegex(ValueError,'pin changed'):ref.restore()
        self.assertEqual(self.pointer.read_bytes(),self.new)
    def test_symlink_pointer_is_rejected(self):
        self.pointer.unlink();self.pointer.symlink_to(self.backup/'pre-migrate-old/READY')
        with self.assertRaises(OSError):self.create()
    def test_source_snapshot_size_change_is_rejected(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new)
        with (self.backup/'pre-migrate-old/monitor.db').open('ab') as stream:stream.write(b'bad')
        with self.assertRaisesRegex(ValueError,'member'):ref.restore()
        self.assertEqual(self.pointer.read_bytes(),self.new)
    def test_invalid_candidate_reference_not_overwritten(self):
        ref=self.create();ref.retain();self.pointer.write_text('{invalid')
        with self.assertRaises(ValueError):ref.restore()
        self.assertEqual(self.pointer.read_text(),'{invalid')
    def test_duplicate_retain_does_not_overwrite_previous_proof(self):
        ref=self.create();ref.retain()
        with self.assertRaises(FileExistsError):ref.retain()
    def test_owner_and_mode_preserved(self):
        ref=self.create();ref.retain();self.pointer.write_bytes(self.new);ref.restore();info=self.pointer.stat()
        self.assertEqual((info.st_uid,info.st_gid),(os.getuid(),os.getgid()))
        self.assertEqual(info.st_mode&0o777,0o600)

if __name__=='__main__':unittest.main()
