//! 모든 커넥션이 같이 쓰는 저장소입니다.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::mpsc::{SendError, Sender};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// 이 간격마다 저장소 전체를 훑어 만료된 키를 지웁니다. 진짜 Redis 기본값(hz 10)과 같은 100ms입니다.
const ACTIVE_EXPIRE_INTERVAL: Duration = Duration::from_millis(100);

/// 키 하나에 들어가는 값의 종류입니다. 경우마다 안에 들고 있는 데이터가 다릅니다.
/// 값을 꺼내 쓰는 곳은 `match`로 모든 경우에 답해야 컴파일됩니다. 종류가 다를 때의 답이 WRONGTYPE입니다.
pub enum Value {
    /// 바이트 그대로 둡니다. Redis 값에는 UTF-8이 아닌 바이트도 들어옵니다.
    Str(Vec<u8>),
    /// 양 끝에서 넣고 빼는 줄입니다. `VecDeque`는 앞뒤 어느 쪽에서 넣고 빼도 나머지를 옮기지 않습니다.
    /// 빈 리스트는 저장하지 않습니다. 마지막 원소를 빼는 쪽이 키도 같이 지웁니다.
    List(VecDeque<Vec<u8>>),
    /// 필드 → 값 묶음입니다. `HashMap`이 아니라 (필드, 값) 쌍을 넣은 순서대로 줄 세운 `Vec`입니다.
    /// 진짜 Redis도 필드가 적으면(512개 이하, 64바이트 이하) 이렇게 한 줄로 저장해서 `HGETALL`이 넣은 순서로 나옵니다.
    /// 빈 해시는 저장하지 않습니다. 마지막 필드를 지우는 쪽이 키도 같이 지웁니다.
    Hash(Vec<(Vec<u8>, Vec<u8>)>),
}

/// 리스트의 어느 쪽 끝인지입니다. `L`로 시작하는 커맨드는 왼쪽(앞), `R`은 오른쪽(뒤)입니다.
#[derive(Clone, Copy)]
pub enum End {
    Left,
    Right,
}

/// 대기자에게 넘겨주는 것입니다. (꺼낸 키, 꺼낸 값) 순서입니다.
pub type Delivery = (Vec<u8>, Vec<u8>);

/// `BLPOP`/`BRPOP`으로 빈 리스트 앞에서 자고 있는 커넥션 하나입니다.
pub struct Waiter {
    /// 기다리는 키 전부입니다. 한 곳에서 받으면 나머지 줄에서도 이름을 지워야 해서 들고 있습니다.
    keys: Vec<Vec<u8>>,
    end: End,
    /// 이 대기자만 받는 우편함의 보내는 쪽입니다. 받는 쪽(`Receiver`)은 자고 있는 커넥션 스레드가 들고 있습니다.
    sender: Sender<Delivery>,
}

impl Waiter {
    /// `BLPOP`이면 앞, `BRPOP`이면 뒤에서 꺼낸 값을 받습니다.
    pub fn end(&self) -> End {
        self.end
    }

    /// 값을 우편함에 넣습니다. 자고 있던 스레드는 이걸로 깨어납니다.
    /// 받는 쪽이 이미 사라졌으면 못 보낸 값을 그대로 돌려줍니다.
    pub fn deliver(self, key: Vec<u8>, value: Vec<u8>) -> Result<(), Vec<u8>> {
        // `send`는 실패하면 보내려던 것을 에러 안에 담아 돌려줍니다. 거기서 값만 꺼냅니다.
        self.sender
            .send((key, value))
            .map_err(|SendError((_, value))| value)
    }
}

/// 값과 만료 시각을 같이 둡니다. 키를 지우면 만료 시각도 같이 사라져서, 둘이 어긋날 일이 없습니다.
pub struct Entry {
    pub value: Value,
    /// `None`이면 TTL이 없는 키입니다.
    pub expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }
}

/// 키 → 값 맵입니다. 맵을 밖에 그대로 내주지 않고 메서드로만 만지게 해서,
/// 키를 읽는 곳이 전부 만료 확인(`live`)을 거치게 합니다.
///
/// 대기자 명단도 여기 같이 둡니다. 저장소와 같은 락 안에 있어야 "넣기 → 명단 확인 → 넘겨주기"가
/// 락 한 번 안에서 끝나고, 그 사이에 다른 커넥션이 끼어들 수 없습니다.
#[derive(Default)]
pub struct Entries {
    map: HashMap<Vec<u8>, Entry>,
    /// `SCAN`이 훑는 줄입니다. 키마다 해시 값(서버가 켜져 있는 동안 바뀌지 않는 번호)을 붙여 번호 순서로 세워 둡니다.
    /// 커서는 "이 번호부터 보면 된다"는 뜻의 번호 하나입니다. 키가 들어오고 나가도 남은 키의 번호는 그대로라서,
    /// 처음부터 끝까지 있던 키는 커서가 그 번호를 지날 때 꼭 한 번 나옵니다.
    /// 드물게 번호가 같은 키가 여럿일 수 있어서 번호마다 키 목록을 둡니다.
    order: BTreeMap<u64, Vec<Vec<u8>>>,
    /// 번호를 매기는 해시 함수입니다. 저장소를 만들 때 한 번 정해지고 바뀌지 않습니다.
    hasher: RandomState,
    /// 번호표 → 대기자입니다. 여기에 있으면 아직 아무 값도 못 받은 것입니다.
    waiters: HashMap<u64, Waiter>,
    /// 키마다 서 있는 사람 줄입니다. 번호표만 먼저 온 순서대로 들어 있습니다.
    queues: HashMap<Vec<u8>, VecDeque<u64>>,
    next_waiter_id: u64,
    /// `EXEC` 안에서 값이 들어왔는데 아직 대기자에게 못 넘긴 키입니다. 들어온 순서대로입니다.
    /// 진짜 Redis는 `EXEC` 중에는 넘기지 않고, `EXEC`가 다 끝난 뒤 남아 있는 값만 넘깁니다.
    ready: Vec<Vec<u8>>,
    /// 누군가 `WATCH` 중인 키 → 그 키가 지금까지 몇 번 바뀌었는지입니다. 아무도 안 보는 키는 여기 없습니다.
    watched: HashMap<Vec<u8>, Watched>,
}

/// `WATCH` 중인 키 하나의 기록입니다.
struct Watched {
    /// 이 키를 보고 있는 커넥션 수입니다. 0이 되면 기록을 지웁니다.
    watchers: usize,
    /// 쓰기 커맨드가 이 키를 바꿀 때마다 1씩 오릅니다. 커넥션은 `WATCH` 때 본 숫자와 `EXEC` 때 숫자를 비교합니다.
    version: u64,
}

impl Entries {
    /// 살아 있는 키만 돌려줍니다. 만료된 키는 여기서 지우고 없는 키로 봅니다 (lazy expiration).
    pub fn live(&mut self, key: &[u8], now: Instant) -> Option<&mut Entry> {
        if self.map.get(key).is_some_and(|entry| entry.is_expired(now)) {
            self.map.remove(key);
            self.leave_order(key);
        }
        self.map.get_mut(key)
    }

    /// 있던 값과 TTL은 통째로 바뀝니다.
    pub fn insert(&mut self, key: Vec<u8>, entry: Entry) {
        if !self.map.contains_key(&key) {
            // 새 키만 `SCAN` 줄에 세웁니다. 줄과 맵이 키를 각자 들고 있어야 해서 여기서 복사합니다.
            let slot = self.hasher.hash_one(&key);
            self.order.entry(slot).or_default().push(key.clone());
        }
        self.map.insert(key, entry);
    }

    /// 살아 있던 키를 지웠으면 true입니다. 이미 만료된 키는 지우기만 하고 false입니다.
    pub fn remove(&mut self, key: &[u8], now: Instant) -> bool {
        let Some(entry) = self.map.remove(key) else {
            return false;
        };
        self.leave_order(key);
        !entry.is_expired(now)
    }

    /// 맵에서 지운 키를 `SCAN` 줄에서도 뺍니다. 맵을 고치는 곳은 전부 이걸 같이 불러야 둘이 어긋나지 않습니다.
    fn leave_order(&mut self, key: &[u8]) {
        leave(&mut self.order, &self.hasher, key);
    }

    /// `SCAN` 한 번 분량입니다. `cursor` 번호부터 키를 `count`개쯤 훑고, (다음 커서, 훑은 것 중 살아 있는 키)를 돌려줍니다.
    /// 다음 커서가 0이면 끝까지 본 것입니다. 번호가 같은 키는 나누지 않고 한 번에 냅니다. 나누면 커서로 중간을 가리킬 수 없습니다.
    /// 저장소 전체가 아니라 훑은 만큼만 일하므로, 키가 아무리 많아도 한 번에 락을 오래 쥐지 않습니다.
    pub fn scan(&self, cursor: u64, count: usize, now: Instant) -> (u64, Vec<&[u8]>) {
        let mut found = Vec::new();
        let mut visited = 0;
        // `range(cursor..)`는 번호가 `cursor` 이상인 칸부터 순서대로 빌려줍니다. 앞 칸은 건너뛰지 않고 아예 안 봅니다.
        for (&slot, keys) in self.order.range(cursor..) {
            // `count`는 1 이상이라, 여기서 멈출 때는 이미 앞 칸을 하나 이상 본 뒤입니다.
            // 그래서 `slot`은 앞 칸 번호보다 커서 0일 수 없고, 0을 "끝"이라는 뜻으로 써도 헷갈리지 않습니다.
            if visited >= count {
                return (slot, found);
            }
            for key in keys {
                visited += 1;
                if self
                    .map
                    .get(key)
                    .is_some_and(|entry| !entry.is_expired(now))
                {
                    found.push(key.as_slice());
                }
            }
        }
        (0, found)
    }

    /// `KEYS`용입니다. 살아 있는 키를 전부 빌려줍니다. 저장소 전체를 한 번에 훑습니다.
    pub fn keys(&self, now: Instant) -> impl Iterator<Item = &[u8]> {
        self.map
            .iter()
            .filter(move |(_, entry)| !entry.is_expired(now))
            .map(|(key, _)| key.as_slice())
    }

    /// DBSIZE용입니다. 진짜 Redis처럼 만료됐지만 아직 안 지워진 키도 셉니다.
    pub fn count(&self) -> usize {
        self.map.len()
    }

    /// 만료된 키를 전부 지웁니다 (active expiration). `retain`은 true를 돌려준 것만 남깁니다.
    pub fn remove_expired(&mut self, now: Instant) {
        // 맵을 한 번만 훑고, 지우는 키만 `SCAN` 줄에서 뺍니다. 줄 전체를 다시 훑으면 키가 100만 개일 때
        // 100ms마다 락을 100ms 넘게 쥐어서, 그동안 `PING`도 기다립니다(실측).
        // 세 필드를 따로 빌려 두면, 맵을 고치는 클로저 안에서 줄을 고치고 해시 함수를 읽을 수 있습니다.
        let (order, hasher) = (&mut self.order, &self.hasher);
        self.map.retain(|key, entry| {
            let expired = entry.is_expired(now);
            if expired {
                leave(order, hasher, key);
            }
            !expired
        });
    }

    /// 대기자를 기다리는 키마다 줄 맨 뒤에 세우고 번호표를 돌려줍니다.
    pub fn add_waiter(&mut self, keys: Vec<Vec<u8>>, end: End, sender: Sender<Delivery>) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id = id.wrapping_add(1);
        for key in &keys {
            // 줄(`queues`)과 대기자(`keys`)가 키를 각자 들고 있어야 해서 여기서는 복사합니다.
            let queue = self.queues.entry(key.clone()).or_default();
            // `BLPOP q q 0`처럼 같은 키를 두 번 적어도 줄에는 한 번만 섭니다.
            if !queue.contains(&id) {
                queue.push_back(id);
            }
        }
        self.waiters.insert(id, Waiter { keys, end, sender });
        id
    }

    /// `key`를 제일 먼저 기다린 대기자를 명단에서 꺼냅니다. 그 대기자가 서 있던 다른 줄에서도 이름을 지웁니다.
    /// 안 지우면 주인 없는 번호표가 그 줄 앞에 남아서, 뒤에 선 진짜 대기자가 값을 못 받습니다.
    pub fn take_waiter(&mut self, key: &[u8]) -> Option<Waiter> {
        let id = self.queues.get_mut(key)?.pop_front()?;
        let waiter = self.waiters.remove(&id)?;
        self.leave_queues(id, &waiter.keys);
        Some(waiter)
    }

    /// 시간이 다 된 대기자가 스스로 명단에서 빠질 때 부릅니다.
    /// true면 아직 명단에 있었던 것, 즉 아무 값도 못 받은 것입니다.
    /// false면 넣는 쪽이 먼저 꺼내 간 것이라, 값이 이미 우편함에 들어 있습니다.
    pub fn remove_waiter(&mut self, id: u64) -> bool {
        let Some(waiter) = self.waiters.remove(&id) else {
            return false;
        };
        self.leave_queues(id, &waiter.keys);
        true
    }

    fn leave_queues(&mut self, id: u64, keys: &[Vec<u8>]) {
        for key in keys {
            let Some(queue) = self.queues.get_mut(key) else {
                continue;
            };
            queue.retain(|&waiting| waiting != id);
            // 아무도 안 서 있는 줄은 남겨 두지 않습니다.
            if queue.is_empty() {
                self.queues.remove(key);
            }
        }
    }

    /// `key` 줄 맨 앞 대기자가 지금 꺼낼 수 있는 키입니다. 그 대기자가 적은 키 순서대로, 처음 차 있는 리스트를 고릅니다.
    /// 진짜 Redis는 대기자를 깨울 때 그 `BLPOP`을 다시 돌리는 셈이라, 값이 들어온 키가 아니라 대기자의 키 순서를 따릅니다.
    /// 고른 키를 복사해서 돌려줍니다. 빌린 채로 두면 꺼내러 갈 때 저장소를 고칠 수 없습니다.
    pub fn source_for_first_waiter(&self, key: &[u8], now: Instant) -> Option<Vec<u8>> {
        let id = self.queues.get(key)?.front()?;
        let waiter = self.waiters.get(id)?;
        waiter
            .keys
            .iter()
            .find(|candidate| {
                self.map.get(candidate.as_slice()).is_some_and(|entry| {
                    !entry.is_expired(now)
                        && matches!(&entry.value, Value::List(list) if !list.is_empty())
                })
            })
            .cloned()
    }

    /// `EXEC` 안에서 이 키에 값이 들어왔다고 적어 둡니다. 기다리는 사람이 없으면 적지 않습니다.
    pub fn mark_ready(&mut self, key: &[u8]) {
        if self.queues.contains_key(key) && !self.ready.iter().any(|ready| ready == key) {
            // 키 이름을 한 벌 복사해 둡니다. 원본은 저장소의 키로 쓰여야 합니다.
            self.ready.push(key.to_vec());
        }
    }

    /// 적어 둔 키를 전부 꺼냅니다. `take`는 그 자리를 빈 `Vec`으로 바꿔 놓습니다.
    pub fn take_ready(&mut self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.ready)
    }

    /// `WATCH`할 때 부릅니다. 이 키의 지금 버전을 돌려줍니다.
    pub fn watch(&mut self, key: &[u8]) -> u64 {
        if let Some(watched) = self.watched.get_mut(key) {
            watched.watchers += 1;
            return watched.version;
        }
        // 처음 보는 키만 복사해서 기록을 만듭니다. 커넥션도 키를 들고 있어야 해서 주인이 둘입니다.
        let watched = Watched {
            watchers: 1,
            version: 0,
        };
        self.watched.insert(key.to_vec(), watched);
        0
    }

    /// `EXEC`, `DISCARD`, 연결 끊김 때 부릅니다. 마지막으로 보던 커넥션이 빠지면 기록도 지웁니다.
    pub fn unwatch(&mut self, key: &[u8]) {
        let Some(watched) = self.watched.get_mut(key) else {
            return;
        };
        watched.watchers = watched.watchers.saturating_sub(1);
        if watched.watchers == 0 {
            self.watched.remove(key);
        }
    }

    /// `WATCH` 때 본 버전과 지금 버전이 다르면 그 사이에 누군가(자기 자신 포함) 이 키를 바꾼 것입니다.
    pub fn changed_since(&self, key: &[u8], seen: u64) -> bool {
        self.watched
            .get(key)
            .is_none_or(|watched| watched.version != seen)
    }

    /// 쓰기 커맨드가 키를 실제로 바꿨을 때 부릅니다. 보는 사람이 없으면 아무것도 안 합니다.
    /// 만료로 지워질 때는 부르지 않습니다. 진짜 Redis 8도 만료만으로는 `EXEC`를 깨지 않습니다.
    pub fn touch(&mut self, key: &[u8]) {
        if let Some(watched) = self.watched.get_mut(key) {
            watched.version = watched.version.wrapping_add(1);
        }
    }

    /// 테스트가 "대기자가 명단에 올라갔는지"를 sleep 없이 확인하는 데 씁니다.
    #[cfg(test)]
    pub fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    /// 테스트가 `SCAN` 줄과 맵이 같은 키를 들고 있는지 확인하는 데 씁니다.
    #[cfg(test)]
    pub fn order_len(&self) -> usize {
        self.order.values().map(Vec::len).sum()
    }

    /// 테스트가 "끊긴 커넥션의 WATCH 기록이 남지 않았는지"를 확인하는 데 씁니다.
    #[cfg(test)]
    pub fn watched_count(&self) -> usize {
        self.watched.len()
    }
}

/// `SCAN` 줄에서 키 하나를 뺍니다. 그 번호 칸이 비면 칸도 지웁니다.
/// `Entries`의 메서드가 아닌 이유: `remove_expired`가 맵을 고치는 도중에 불러야 해서, `self` 전체가 아니라 필드 두 개만 받습니다.
fn leave(order: &mut BTreeMap<u64, Vec<Vec<u8>>>, hasher: &RandomState, key: &[u8]) {
    let slot = hasher.hash_one(key);
    let Some(keys) = order.get_mut(&slot) else {
        return;
    };
    keys.retain(|kept| kept != key);
    if keys.is_empty() {
        order.remove(&slot);
    }
}

/// 커넥션 스레드 여러 개가 같은 `Db` 하나를 봅니다. (`main`에서 `Arc`로 나눠 줍니다)
/// `Mutex`가 한 번에 한 스레드만 안을 만지게 막습니다.
#[derive(Default)]
pub struct Db {
    entries: Mutex<Entries>,
}

impl Db {
    /// 락을 잡고 저장소를 엽니다. 돌려받은 guard가 사라질 때 락이 저절로 풀립니다.
    pub fn lock(&self) -> MutexGuard<'_, Entries> {
        // 락을 잡은 스레드가 패닉하면 락이 poison 됩니다. 그래도 안의 데이터를 그대로 씁니다.
        // 락 안에서 패닉할 수 있는 코드(`unwrap`, 범위 밖 인덱스)를 쓰지 않아서 반쯤 바뀐 상태가 남지 않기 때문입니다.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// 아무도 다시 읽지 않는 키도 결국 지워지게 합니다. 서버가 켜져 있는 동안 끝나지 않습니다.
pub fn expire_forever(db: &Db) {
    loop {
        thread::sleep(ACTIVE_EXPIRE_INTERVAL);
        // guard가 이 문장 끝에서 바로 사라져서, 락은 훑는 동안만 잡고 자는 동안에는 풉니다.
        // 키가 아주 많으면 훑는 동안 다른 커넥션이 기다립니다. 그때는 Redis처럼 일부만 뽑아 보는 방식으로 바꿉니다.
        db.lock().remove_expired(Instant::now());
    }
}
