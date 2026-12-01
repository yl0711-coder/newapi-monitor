"""Retain/restore only migration-reference metadata. Never restore SQLite data.

The old image still verifies pinned DB hashes/schema/counts and both live
stores. An extra normal-format reference protects the old pair from the
existing Go retention scanner while the candidate owns the primary pointer.
"""
import hashlib
import json
import os
from pathlib import Path,PurePosixPath
import re
import secrets
import stat

MAX_CONTROL=65536
def read_control(path):
    fd=os.open(path,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW)
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or not 0<info.st_size<=MAX_CONTROL:raise ValueError('invalid reference control file')
        raw=stream.read(MAX_CONTROL+1)
        if len(raw)!=info.st_size:raise ValueError('reference control changed')
    return raw,info

def validate_reference(raw,root,stores):
    doc=json.loads(raw);leaf=doc['snapshot_dir']
    if doc['format_version']!=1 or not re.fullmatch(r'pre-migrate-[A-Za-z0-9._-]+',leaf):raise ValueError('invalid reference snapshot')
    directory=root/leaf
    if root.resolve(strict=True)!=root or directory.resolve(strict=True)!=directory or not directory.is_dir():raise ValueError('noncanonical snapshot root')
    manifest,_=read_control(directory/'manifest.json');ready,_=read_control(directory/'READY')
    digest=hashlib.sha256(manifest).hexdigest();m=json.loads(manifest)
    if doc['manifest_sha256']!=digest or ready.strip()!=('sha256:'+digest).encode():raise ValueError('snapshot manifest/READY mismatch')
    expected={'main':(PurePosixPath(stores[0]).name,'monitor.db'),'facts':(PurePosixPath(stores[1]).name,'usage-facts.db')}
    members=m['stores']
    if m['format_version']!=1 or m['migration_plan']!=doc['migration_plan'] or len(members)!=2:raise ValueError('snapshot plan/store mismatch')
    if {x['role']:(x['source_file'],x['snapshot_file']) for x in members}!=expected:raise ValueError('snapshot member mismatch')
    for member in members:
        path=directory/member['snapshot_file'];info=path.lstat()
        if member['present'] is not True or not stat.S_ISREG(info.st_mode) or path.resolve(strict=True)!=path or info.st_size!=member['size_bytes']:raise ValueError('snapshot member missing or altered')
    return doc

def atomic_control(path,raw,owner,*,new=False):
    if path.parent.resolve(strict=True)!=path.parent:raise ValueError('noncanonical reference target')
    if new and os.path.lexists(path):raise FileExistsError('reference pin already exists')
    if os.path.lexists(path):read_control(path)
    temp=path.with_name(path.name+'.release-tmp-'+secrets.token_hex(8))
    try:
        fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,'wb') as stream:
            os.fchown(stream.fileno(),owner[0],owner[1]);stream.write(raw);stream.flush();os.fsync(stream.fileno())
        if new:os.link(temp,path,follow_symlinks=False);temp.unlink()
        else:os.replace(temp,path)
        directory=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(directory)
        finally:os.close(directory)
    finally:
        if temp.exists():temp.unlink()

class RollbackReference:
    def __init__(self,c,mounts,*,saved=False):
        self.c=c;self.root=mounts['/backup'];self.stores=c.STORES
        if self.root.resolve(strict=True)!=self.root:raise ValueError('noncanonical backup mount')
        if len(self.stores)!=2 or self.stores[0]==self.stores[1] or any(str(PurePosixPath(x))!=x or PurePosixPath(x).parent!=PurePosixPath('/data') for x in self.stores):raise ValueError('unexpected store paths')
        key=hashlib.sha256(('main-facts\0'+'\0'.join(self.stores)).encode()).hexdigest()[:32]
        self.path=self.root/('.pre-migration-plan-'+key+'.json')
        token=hashlib.sha256((str(c.STAGE)+'\0'+c.NEW_REV).encode()).hexdigest()[:24]
        self.pin=self.root/('.pre-migration-plan-release-'+token+'.json')
        self.raw,info=read_control(c.STAGE/'previous-migration-reference.json' if saved else self.path)
        if saved:_,info=read_control(self.pin)
        self.owner=(info.st_uid,info.st_gid)
        self.doc=validate_reference(self.raw,self.root,self.stores)

    def retain(self):
        self.c.write_new(self.c.STAGE/'previous-migration-reference.json',self.raw.decode())
        atomic_control(self.pin,self.raw,self.owner,new=True)
        validate_reference(read_control(self.pin)[0],self.root,self.stores)
        self.c.emit('previous_migration_reference_retained',snapshot=self.doc['snapshot_dir'],
            reference_sha256=hashlib.sha256(self.raw).hexdigest(),pin=self.pin.name,sqlite_data_restored=False)

    def restore(self):
        raw,_=read_control(self.pin)
        if raw!=self.raw:raise ValueError('old reference pin changed')
        validate_reference(raw,self.root,self.stores)
        active,_=read_control(self.path)
        validate_reference(active,self.root,self.stores)
        if active==raw:
            self.c.emit('previous_migration_reference_unchanged',sqlite_data_restored=False);return
        saved=self.c.STAGE/'candidate-migration-reference.json'
        if saved.exists():
            if read_control(saved)[0]!=active:raise ValueError('different candidate reference already saved')
        else:self.c.write_new(saved,active.decode())
        atomic_control(self.path,raw,self.owner)
        if read_control(self.path)[0]!=raw:raise ValueError('old reference restore mismatch')
        validate_reference(read_control(self.path)[0],self.root,self.stores)
        self.c.emit('previous_migration_reference_restored',snapshot=self.doc['snapshot_dir'],
            candidate_reference_retained=True,sqlite_data_restored=False)
