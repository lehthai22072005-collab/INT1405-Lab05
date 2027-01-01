import json
import os
from pathlib import Path
import threading
import time
import uuid
if __package__:
    from .core import Engine,Worker,Cluster,LabError,integer
else:
    from core import Engine,Worker,Cluster,LabError,integer


class WAL:
    def __init__(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        self.records=[]
        if self.path.exists():
            lines=self.path.read_bytes().splitlines(keepends=True)
            for i,line in enumerate(lines):
                if not line.endswith(b'\n') and i==len(lines)-1:break
                self.records.append(json.loads(line))
        # Remove only a trailing incomplete record, before appending future WAL.
        if self.path.exists() and self.path.read_bytes() and not self.path.read_bytes().endswith(b'\n'):
            with self.path.open('wb') as stream:
                for record in self.records:stream.write((json.dumps(record)+'\n').encode())
                stream.flush();os.fsync(stream.fileno())

    def append(self,kind,**data):
        record=dict(lsn=len(self.records)+1,kind=kind,at=time.time(),**data)
        with self.path.open('a',encoding='utf-8') as stream:
            stream.write(json.dumps(record,ensure_ascii=False)+'\n');stream.flush();os.fsync(stream.fileno())
        self.records.append(record)
        return record


class TransactionWorker(Worker):
    def __init__(self,*args,wal_dir,**kwargs):
        super().__init__(*args,**kwargs);self.wal=WAL(Path(wal_dir)/f'{self.actor}.jsonl')
        self.transactions={};self.balance=1000;self.abort_next=False;self.coordinator=self.actor=='COORD'
        for rec in self.wal.records:
            tx=rec.get('tx')
            if rec['kind']=='START':self.transactions[tx]=dict(state='WAIT',delta=rec['delta'])
            elif rec['kind']=='PREPARED':self.transactions[tx]=dict(state='READY',delta=rec['delta'])
            elif rec['kind']=='DECISION':self.transactions[tx]=dict(state=rec['decision'],delta=rec.get('delta',0))
            elif rec['kind'] in ['COMMIT','ABORT']:
                self.transactions[tx]=dict(state=rec['kind'],delta=rec.get('delta',0));self.balance=rec['balance']
        if self.wal.records:self.event('RECOVERY',f'Đọc lại {len(self.wal.records)} bản ghi WAL',balance=self.balance)
        if self.coordinator:
            for tx,info in list(self.transactions.items()):
                if info['state']=='WAIT':
                    self.wal.append('DECISION',tx=tx,decision='ABORT',delta=info['delta'])
                    info['state']='ABORT';self.event('RECOVERY_ABORT',f'{tx}: chưa có quyết định bền vững → ABORT')

    def state(self):
        return dict(role='Coordinator' if self.coordinator else 'Participant',balance=self.balance,transactions=self.transactions,abort_next=self.abort_next,wal=self.wal.records[-25:],wal_file=str(self.wal.path),storage='JSONL + flush + fsync')

    def decide(self,tx,decision):
        with self.lock:
            info=self.transactions.get(tx)
            if info and info['state']==decision:return dict(ack=decision,idempotent=True)
            if info and info['state'] in ['COMMIT','ABORT']:raise LabError('Không được đảo quyết định đã ghi WAL.')
            if decision=='COMMIT' and (not info or info['state']!='READY'):raise LabError('Chưa PREPARED nên không được COMMIT.')
            delta=info['delta'] if info else 0
            balance=self.balance+(delta if decision=='COMMIT' else 0)
            self.wal.append(decision,tx=tx,delta=delta,balance=balance)
            self.balance=balance;self.transactions[tx]=dict(state=decision,delta=delta)
            self.event(decision,f'{tx}: {decision}, số dư {balance}')
            return dict(ack=decision)

    def background(self):
        while True:
            time.sleep(.6)
            with self.lock:pending=[(tx,dict(info)) for tx,info in self.transactions.items() if info['state'] in (['COMMIT','ABORT'] if self.coordinator else ['READY'])]
            if self.coordinator:
                for tx,info in pending:
                    for peer in ['P1','P2','P3']:
                        try:self.call(peer,'DECIDE',tx=tx,decision=info['state'])
                        except LabError:pass
            else:
                for tx,info in pending:
                    try:
                        decision=self.call('COORD','QUERY',tx=tx)['decision']
                        if decision in ['COMMIT','ABORT']:self.decide(tx,decision)
                    except LabError:pass

    def handle(self,op,data):
        if op=='QUERY':
            with self.lock:return dict(decision=self.transactions.get(data['tx'],{}).get('state','UNKNOWN'))
        if op=='MODE':self.abort_next=bool(data.get('abort'));return dict(abort_next=self.abort_next)
        if op=='PREPARE':
            tx,delta=data['tx'],data['delta']
            with self.lock:
                old=self.transactions.get(tx)
                if old:return dict(vote='COMMIT' if old['state'] in ['READY','COMMIT'] else 'ABORT')
                if self.abort_next or any(x['state']=='READY' for x in self.transactions.values()) or self.balance+delta<0:
                    self.abort_next=False;self.wal.append('ABORT',tx=tx,delta=0,balance=self.balance)
                    self.transactions[tx]=dict(state='ABORT',delta=0);self.event('VOTE_ABORT',f'{tx}: từ chối/khóa bận')
                    return dict(vote='ABORT')
                self.wal.append('PREPARED',tx=tx,delta=delta)
                self.transactions[tx]=dict(state='READY',delta=delta);self.event('VOTE_COMMIT',f'{tx}: READY, giữ khóa và chờ quyết định')
                return dict(vote='COMMIT')
        if op=='DECIDE':return self.decide(data['tx'],data['decision'])
        if op=='RUN' and self.coordinator:
            delta=data['delta'];tx='T'+uuid.uuid4().hex[:10]
            with self.lock:
                if any(x['state']=='WAIT' for x in self.transactions.values()):raise LabError('Giao dịch trước còn chờ quyết định.')
                self.wal.append('START',tx=tx,delta=delta);self.transactions[tx]=dict(state='WAIT',delta=delta)
            self.event('PREPARE',f'{tx}: gửi VOTE_REQUEST đến P1, P2, P3')
            votes={}
            for peer in ['P1','P2','P3']:
                try:votes[peer]=self.call(peer,'PREPARE',tx=tx,delta=delta)['vote']
                except LabError:votes[peer]='TIMEOUT'
            decision='COMMIT' if all(v=='COMMIT' for v in votes.values()) else 'ABORT'
            if data.get('crash_after_prepare') and decision=='COMMIT':
                self.event('CRASH_POINT',f'{tx}: tất cả READY, chưa ghi quyết định')
                return dict(tx=tx,votes=votes,decision='WAIT',crash_point=True)
            with self.lock:
                self.wal.append('DECISION',tx=tx,decision=decision,delta=delta);self.transactions[tx]['state']=decision
            self.event('GLOBAL_'+decision,f'{tx}: quyết định đã fsync trước khi gửi mạng')
            acknowledgements={}
            for peer in ['P1','P2','P3']:
                try:acknowledgements[peer]=self.call(peer,'DECIDE',tx=tx,decision=decision)
                except LabError:acknowledgements[peer]='Chưa ACK; sẽ thử gửi lại'
            return dict(tx=tx,votes=votes,decision=decision,acknowledgements=acknowledgements)
        raise LabError('Operation không hợp lệ.')


class Lab(Engine):
    config=dict(number=5,title='Two-Phase Commit & Recovery',subtitle='1 Coordinator + 3 Participant · TCP · WAL fsync',port=5105,
        scenarios=[['commit','01 · Tất cả COMMIT'],['abort','02 · P3 từ chối'],['crash','03 · Coordinator crash']],
        fields=[dict(name='delta',label='Thay đổi số dư mỗi node',type='number',value=100,min=-1000,max=1000),dict(name='node',label='Tiến trình',type='select',options=['COORD','P1','P2','P3'])],
        actions=[['start','Khởi động'],['recover','Phục hồi Coordinator'],['restart','Reboot node từ WAL'],['reset','Thí nghiệm mới']],
        note='Lab này bắt buộc lưu WAL trên đĩa. READY không được tự ABORT khi timeout. Không dùng hệ quản trị; WAL JSONL được flush và fsync.')

    def __init__(self,runtime=None):
        super().__init__();self.runtime=Path(runtime or Path(__file__).parent/'runtime');self.new_cluster(resume=True)

    def new_cluster(self,resume=False):
        self.close();self.runtime.mkdir(parents=True,exist_ok=True)
        pointer=self.runtime/'current.txt'
        session=pointer.read_text().strip() if resume and pointer.exists() else uuid.uuid4().hex
        if len(session)!=32 or any(c not in '0123456789abcdef' for c in session):raise LabError('Mã phiên WAL không hợp lệ.')
        self.wal_dir=self.runtime/session
        temp=self.runtime/'current.tmp';temp.write_text(session);temp.replace(pointer)
        self.cluster=Cluster(TransactionWorker,['COORD','P1','P2','P3'],{p:dict(wal_dir=str(self.wal_dir)) for p in ['COORD','P1','P2','P3']})

    def action(self,action,data):
        if action=='reset':self.new_cluster();self.events.clear();return dict(message='Phiên WAL mới; file phiên cũ vẫn giữ trong runtime/.')
        if action=='start':self.cluster.start_all();return dict(message='Đã chạy Coordinator và 3 Participant.')
        if action=='recover':self.cluster.start('COORD');time.sleep(.8);return dict(message='Coordinator đọc WAL và gửi lại quyết định; giao dịch chưa có quyết định được ABORT.')
        if action=='restart':
            node=self.check_actor(data.get('node','P1'));self.cluster.stop(node);self.cluster.start(node);time.sleep(.8)
            return dict(node=node,recovered=self.cluster.call(node,'STATE'))
        if action in ['commit','abort','crash']:
            if not any(self.cluster.online(p) for p in self.cluster.actors):self.cluster.start_all()
            if not self.cluster.online('COORD'):raise LabError('Khởi động hoặc phục hồi Coordinator trước.')
            delta=integer(data,'delta',100,low=-1000,high=1000)
            if action=='abort':self.cluster.call('P3','MODE',abort=True)
            result=self.cluster.call('COORD','RUN',delta=delta,crash_after_prepare=action=='crash',timeout=15)
            if result.get('crash_point'):
                self.cluster.stop('COORD');self.event('CRASH',f"Đã kill Coordinator sau PREPARE của {result['tx']}; các participant vẫn READY")
            self.links=[dict(source='COORD',target=p,label=result['votes'][p]) for p in ['P1','P2','P3']]
            return result
        raise LabError('Thao tác không hợp lệ.')
