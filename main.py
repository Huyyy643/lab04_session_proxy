"""Lecture 07: Client-Centric Session Proxy.

Proxy dung giua client va 3 replica (S1..S3), giu hai vector cua phien:
    V_write: cac ghi cua chinh client      -> Read-Your-Writes
    V_read : cac ghi client da nhin thay   -> Monotonic Reads
Replica dong bo ngam voi do tre mang khac nhau, nen chung thuc su lech nhau mot luc.
"""
import threading
import time
from dataclasses import dataclass

N = 3


def dominates(a, b):
    return all(x >= y for x, y in zip(a, b))


def merge(a, b):
    return [max(x, y) for x, y in zip(a, b)]


@dataclass(frozen=True)
class Write:
    seq: int            # so thu tu tai replica goc
    origin: int         # replica nhan ghi dau tien
    stamp: int          # Lamport timestamp: ghi sau (nhan qua) luon co stamp lon hon
    deps: tuple         # vector cua replica goc ngay truoc khi ghi
    key: str
    value: str


class Replica:
    def __init__(self, pid, delays):
        self.pid, self.name = pid, f'S{pid + 1}'
        self.delays = delays            # delays[j]: do tre gui toi replica j (giay)
        self.peers = []
        self.online = True
        self.lock = threading.RLock()
        self.vector = [0] * N
        self.stamp = 0
        self.values = {}                # key -> Write dang thang
        self.history = []               # write set, de replica khac lay phan con thieu
        self.pending = []               # ghi den som, con thieu phu thuoc

    def write(self, key, value):
        with self.lock:
            w = Write(self.vector[self.pid] + 1, self.pid, self.stamp + 1, tuple(self.vector), key, value)
            self.receive(w)
        for peer in self.peers:         # nhan ban bat dong bo, moi duong mot do tre
            if peer is not self:
                t = threading.Timer(self.delays[peer.pid], peer.receive, args=(w,))
                t.daemon = True
                t.start()
        return w

    def receive(self, w):
        """Chi ap dung khi du phu thuoc nhan qua; chua du thi de vao hang cho."""
        with self.lock:
            self.pending.append(w)
            progress = True
            while progress:
                progress = False
                for x in sorted(self.pending, key=lambda p: p.stamp):
                    if x.seq <= self.vector[x.origin]:
                        self.pending.remove(x)                      # trung lap
                    elif x.seq == self.vector[x.origin] + 1 and dominates(self.vector, x.deps):
                        self.pending.remove(x)
                        self._apply(x)
                        progress = True

    def _apply(self, w):
        current = self.values.get(w.key)
        # Hai ghi dong thoi: (stamp, origin) lon hon thang, moi replica chon giong nhau.
        if current is None or (w.stamp, w.origin) > (current.stamp, current.origin):
            self.values[w.key] = w
        self.vector[w.origin] = w.seq
        self.stamp = max(self.stamp, w.stamp)
        self.history.append(w)

    def missing_for(self, vector, required):
        with self.lock:
            return [w for w in self.history if vector[w.origin] < w.seq <= required[w.origin]]

    def get(self, key):
        with self.lock:
            w = self.values.get(key)
            return (w.value if w else None), list(self.vector)


class SessionProxy:
    def __init__(self, name, replicas, stall_timeout=2.0):
        self.name, self.replicas, self.stall_timeout = name, replicas, stall_timeout
        self.v_write, self.v_read = [0] * N, [0] * N

    def _catch_up(self, r):
        """Dam bao replica r khong cu hon nhung gi phien nay da ghi/da doc."""
        required = merge(self.v_write, self.v_read)
        if dominates(r.vector, required):
            return
        print(f'[PROXY] Validation Failed! {r.name} Clock {r.vector} < Session {required}')
        deadline, stalled = time.monotonic() + self.stall_timeout, False
        while not dominates(r.vector, required):
            for src in self.replicas:
                if src is r or not src.online:
                    continue
                for w in src.missing_for(r.vector, required):
                    print(f'[PROXY] Fetching missing Write Set ({w.key}={w.value!r}) from {src.name} '
                          f'-> Applying to {r.name}')
                    r.receive(w)
            if dominates(r.vector, required):
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f'{r.name} cannot satisfy session guarantees')
            if not stalled:
                print('[PROXY] No reachable replica has the write set -> STALL')
                stalled = True
            time.sleep(.05)
        print(f'[{r.name}] State Updated to {r.vector}')

    def write(self, sid, key, value):
        r = self.replicas[sid]
        # Dong bo truoc khi ghi: ghi moi phai xep SAU moi ghi/doc truoc do cua phien.
        # Thieu buoc nay, ghi cu o replica khac co the de len ghi moi.
        self._catch_up(r)
        r.write(key, value)
        self.v_write = merge(self.v_write, r.vector)
        print(f'[{self.name}] Write {key}={value!r} -> {r.name} ACK | V_write={self.v_write}')

    def read(self, sid, key):
        r = self.replicas[sid]
        print(f'[{self.name}] Read {key} -> {r.name} Clock={r.vector}')
        self._catch_up(r)
        value, vector = r.get(key)
        self.v_read = merge(self.v_read, vector)
        print(f'[{r.name}] Read Executed -> Returns {value!r} | V_read={self.v_read}')
        return value


def cluster(delay):
    replicas = [Replica(i, [delay] * N) for i in range(N)]
    for r in replicas:
        r.peers = replicas
    return replicas


def demo():
    print('=== 1. Read-Your-Writes: ghi S1, doc ngay S2 con cu ===')
    rs = cluster(delay=1.0)
    alice = SessionProxy('CLIENT', rs)
    alice.write(0, 'Name', 'Alice')
    assert rs[1].get('Name')[0] is None, 'S2 phai dang cu'
    assert alice.read(1, 'Name') == 'Alice'

    print('\n=== 2. Ghi lien tiep o hai replica, doc o replica thu ba ===')
    rs = cluster(delay=1.0)
    c = SessionProxy('CLIENT', rs)
    c.write(1, 'Name', 'Alice')
    c.write(0, 'Name', 'Bob')
    assert c.read(2, 'Name') == 'Bob'

    print('\n=== 3. Monotonic Reads: nguoi khac ghi, client doc S1 roi chuyen sang S3 ===')
    rs = cluster(delay=1.0)
    writer, reader = SessionProxy('WRITER', rs), SessionProxy('READER', rs)
    writer.write(0, 'Price', 'v1')
    time.sleep(1.2)
    writer.write(0, 'Price', 'v2')
    assert reader.read(0, 'Price') == 'v2'
    print(f"[SYSTEM] Doc thang S3 khong qua proxy: {rs[2].get('Price')[0]!r} (lui ve qua khu)")
    assert rs[2].get('Price')[0] == 'v1'
    assert reader.read(2, 'Price') == 'v2'

    print('\n=== 4. Stall: replica duy nhat giu write set tam mat ket noi ===')
    rs = cluster(delay=60)
    c = SessionProxy('CLIENT', rs)
    c.write(0, 'Name', 'Carol')
    rs[0].online = False
    print('[SYSTEM] S1 offline')

    def back():
        print('[SYSTEM] S1 online again')
        rs[0].online = True
    threading.Timer(.6, back).start()
    start = time.monotonic()
    assert c.read(1, 'Name') == 'Carol'
    assert time.monotonic() - start >= .5
    rs[0].online = rs[1].online = False
    print('[SYSTEM] S1, S2 offline')
    c.stall_timeout = .4
    try:
        c.read(2, 'Name')
        raise AssertionError('phai bao loi thay vi tra du lieu cu')
    except TimeoutError as e:
        print(f'[PROXY] Timeout: {e} -> bao loi, khong tra du lieu cu')

    print('\n=== 5. Hoi tu: sau khi nhan ban ngam xong, 3 replica giong nhau ===')
    rs = cluster(delay=.3)
    a, b = SessionProxy('CLIENT_A', rs), SessionProxy('CLIENT_B', rs)
    a.write(0, 'Name', 'from-A')
    b.write(2, 'Name', 'from-B')        # dong thoi voi A
    time.sleep(.8)
    final = [r.get('Name') for r in rs]
    print(f'[SYSTEM] S1, S2, S3 = {final}')
    assert final[0] == final[1] == final[2]
    print('\n[SYSTEM] Read-Your-Writes and Monotonic Reads Guarantees Preserved!')


if __name__ == '__main__':
    demo()
