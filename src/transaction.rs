//! 커넥션 하나가 들고 있는 `MULTI` / `EXEC` / `DISCARD` / `WATCH` 상태입니다.
//!
//! 저장소(`Db`)는 모든 커넥션이 같이 쓰지만, "지금 `MULTI` 중인지", "무엇을 쌓아 뒀는지",
//! "무엇을 `WATCH`했는지"는 커넥션마다 다릅니다. 그래서 저장소가 아니라 커넥션이 들고 있습니다.

use std::time::Instant;

use crate::command::{Outcome, build_reply, precheck, run_queued, serve_ready};
use crate::db::Db;
use crate::reply::{array_header, error_reply, null_array};

#[derive(Default)]
pub struct Transaction {
    /// `MULTI` 뒤에 쌓인 커맨드입니다. 파싱하지 않은 인자 목록 그대로 둡니다.
    /// 파싱은 `EXEC` 때 그 시각으로 합니다. 그래야 `SET k v EX 10`의 10초가 `EXEC`부터 셉니다.
    /// `None`이면 `MULTI` 중이 아닙니다.
    queued: Option<Vec<Vec<Vec<u8>>>>,
    /// 쌓다가 모르는 커맨드나 인자 개수 에러가 났는지입니다. 났으면 `EXEC`는 하나도 실행하지 않습니다.
    broken: bool,
    /// `WATCH`한 키와 그때 본 버전입니다.
    watching: Vec<(Vec<u8>, u64)>,
}

impl Transaction {
    /// 커넥션이 명령 하나를 받을 때마다 부릅니다. 트랜잭션과 상관없는 명령은 `build_reply`로 그대로 넘깁니다.
    pub fn handle(&mut self, command: Vec<Vec<u8>>, db: &Db, now: Instant) -> Outcome {
        let Some(name) = command.first() else {
            // 빈 명령에는 `MULTI` 중이어도 아무 응답을 하지 않습니다.
            return build_reply(command, db, now);
        };
        let name = name.to_ascii_uppercase();
        let controls = matches!(name.as_slice(), b"MULTI" | b"EXEC" | b"DISCARD" | b"WATCH");

        // 트랜잭션 밖의 보통 명령은 지금까지처럼 바로 실행합니다. 인자 검사도 `build_reply`가 합니다.
        if !controls && self.queued.is_none() {
            return build_reply(command, db, now);
        }

        // 여기부터는 `MULTI` 중이거나, 트랜잭션 커맨드 자신입니다. 이름과 인자 개수를 먼저 봅니다.
        if let Err(message) = precheck(&command) {
            if name.as_slice() == b"EXEC" {
                // `EXEC x`만 특별합니다. 진짜 Redis는 이걸 EXECABORT로 답하고 트랜잭션을 끝냅니다.
                self.reset(db);
                return Outcome::Reply(exec_abort(&message));
            }
            // `MULTI` 중이면 이 트랜잭션은 깨졌다고 적어 둡니다. 쌓지는 않습니다.
            if self.queued.is_some() {
                self.broken = true;
            }
            return Outcome::Reply(error_reply(&message));
        }

        let reply = match name.as_slice() {
            b"MULTI" => self.multi(),
            b"EXEC" => self.exec(db, now),
            b"DISCARD" => self.discard(db),
            b"WATCH" => self.watch(command, db),
            // 위에서 `MULTI` 중이 아니면 이미 돌아갔으므로, 여기는 `MULTI` 중인 보통 명령입니다.
            _ => {
                if let Some(queued) = &mut self.queued {
                    queued.push(command);
                }
                b"+QUEUED\r\n".to_vec()
            }
        };
        Outcome::Reply(reply)
    }

    /// 연결이 끊길 때 부릅니다. 이 커넥션이 남긴 `WATCH` 기록을 저장소에서 지웁니다.
    pub fn close(&mut self, db: &Db) {
        self.reset(db);
    }

    fn multi(&mut self) -> Vec<u8> {
        // 중첩은 에러지만 트랜잭션을 깨지는 않습니다. 진짜 Redis도 이 뒤의 `EXEC`는 정상 실행합니다.
        if self.queued.is_some() {
            return error_reply(b"ERR MULTI calls can not be nested");
        }
        self.queued = Some(Vec::new());
        b"+OK\r\n".to_vec()
    }

    fn exec(&mut self, db: &Db, now: Instant) -> Vec<u8> {
        // `take`는 쌓인 목록을 꺼내고 그 자리를 `None`으로 바꿉니다. 이 줄에서 `MULTI` 상태가 끝납니다.
        let Some(queued) = self.queued.take() else {
            return error_reply(b"ERR EXEC without MULTI");
        };
        let broken = std::mem::take(&mut self.broken);
        let watching = std::mem::take(&mut self.watching);

        // 확인부터 마지막 커맨드까지 락 한 번 안에서 합니다. 그 사이에 다른 커넥션이 끼어들 수 없습니다.
        let mut entries = db.lock();
        let changed = watching
            .iter()
            .any(|(key, seen)| entries.changed_since(key, *seen));
        // 성공하든 실패하든 `EXEC`가 끝나면 `WATCH`는 전부 풀립니다.
        for (key, _) in &watching {
            entries.unwatch(key);
        }
        // 둘 다 해당하면 EXECABORT가 이깁니다. 진짜 Redis가 그 순서로 봅니다.
        if broken {
            return error_reply(b"EXECABORT Transaction discarded because of previous errors.");
        }
        // 에러가 아니라 nil 배열입니다. "실행하지 않았다"는 뜻이고, 클라이언트는 보통 처음부터 다시 시도합니다.
        if changed {
            return null_array();
        }

        let mut reply = array_header(queued.len());
        for command in queued {
            reply.extend_from_slice(&run_queued(command, &mut entries, now));
        }
        // `EXEC` 안에서 들어온 값을 대기자에게 넘기는 건 다 실행한 다음입니다.
        serve_ready(&mut entries, now);
        reply
    }

    fn discard(&mut self, db: &Db) -> Vec<u8> {
        if self.queued.is_none() {
            return error_reply(b"ERR DISCARD without MULTI");
        }
        self.reset(db);
        b"+OK\r\n".to_vec()
    }

    fn watch(&mut self, command: Vec<Vec<u8>>, db: &Db) -> Vec<u8> {
        // 트랜잭션을 깨지는 않습니다. 이 뒤의 `EXEC`는 정상 실행됩니다.
        if self.queued.is_some() {
            return error_reply(b"ERR WATCH inside MULTI is not allowed");
        }
        let mut entries = db.lock();
        // 맨 앞은 `WATCH`라는 이름이라 건너뜁니다.
        for key in command.into_iter().skip(1) {
            // 이미 보고 있는 키는 다시 적지 않습니다. 처음 본 버전이 기준입니다.
            if self.watching.iter().any(|(watched, _)| *watched == key) {
                continue;
            }
            let version = entries.watch(&key);
            self.watching.push((key, version));
        }
        b"+OK\r\n".to_vec()
    }

    /// `MULTI` 상태와 `WATCH`를 전부 처음으로 돌립니다.
    fn reset(&mut self, db: &Db) {
        self.queued = None;
        self.broken = false;
        if self.watching.is_empty() {
            return;
        }
        let mut entries = db.lock();
        for (key, _) in self.watching.drain(..) {
            entries.unwatch(&key);
        }
    }
}

/// `EXEC x`에 대한 답입니다. 원래 에러 문구에서 `ERR `를 떼고 뒤에 붙입니다.
fn exec_abort(message: &[u8]) -> Vec<u8> {
    let reason = message.strip_prefix(b"ERR ").unwrap_or(message);
    let mut abort = b"EXECABORT Transaction discarded because of: ".to_vec();
    abort.extend_from_slice(reason);
    error_reply(&abort)
}

#[cfg(test)]
mod tests {
    //! 기대 바이트는 전부 진짜 Redis 8.10.2에 커넥션 두 개로 같은 순서대로 보내서 받은 값입니다.
    //! `Transaction` 하나가 커넥션 하나입니다. 둘을 만들면 손님 둘이 같은 저장소를 쓰는 장면이 됩니다.
    use super::*;
    use std::time::Duration;

    fn send(transaction: &mut Transaction, db: &Db, parts: &[&str]) -> Vec<u8> {
        send_at(transaction, db, Instant::now(), parts)
    }

    fn send_at(transaction: &mut Transaction, db: &Db, now: Instant, parts: &[&str]) -> Vec<u8> {
        let command = parts.iter().map(|part| part.as_bytes().to_vec()).collect();
        match transaction.handle(command, db, now) {
            Outcome::Reply(reply) => reply,
            Outcome::Block(blocked) => blocked.wait(db),
        }
    }

    #[test]
    fn 쌓았다가_exec에서_한_번에_실행하고_응답을_배열로_모은다() {
        let db = Db::default();
        let mut a = Transaction::default();
        assert_eq!(send(&mut a, &db, &["MULTI"]), b"+OK\r\n");
        assert_eq!(send(&mut a, &db, &["SET", "k", "1"]), b"+QUEUED\r\n");
        assert_eq!(send(&mut a, &db, &["INCR", "k"]), b"+QUEUED\r\n");
        // 쌓는 동안에는 실행되지 않습니다. 다른 커넥션에서 보면 아직 없습니다.
        let mut b = Transaction::default();
        assert_eq!(send(&mut b, &db, &["GET", "k"]), b"$-1\r\n");
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*2\r\n+OK\r\n:2\r\n");
        assert_eq!(send(&mut b, &db, &["GET", "k"]), b"$1\r\n2\r\n");
        // 빈 트랜잭션은 빈 배열입니다. 소문자도 됩니다.
        assert_eq!(send(&mut a, &db, &["multi"]), b"+OK\r\n");
        assert_eq!(send(&mut a, &db, &["exec"]), b"*0\r\n");
    }

    #[test]
    fn 실행_중_에러는_그_칸만_에러이고_되돌리지_않는다() {
        let db = Db::default();
        let mut a = Transaction::default();
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["SET", "s", "v"]);
        send(&mut a, &db, &["LPUSH", "s", "x"]);
        send(&mut a, &db, &["GET", "s"]);
        assert_eq!(
            send(&mut a, &db, &["EXEC"]),
            b"*3\r\n+OK\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n$1\r\nv\r\n"
        );
    }

    #[test]
    fn 쌓을_때는_이름과_인자_개수만_보고_나머지는_exec에서_본다() {
        let db = Db::default();
        let mut a = Transaction::default();
        send(&mut a, &db, &["MULTI"]);
        // 인자 개수 표(-4, -1)는 넘기지만 parse에서 걸리는 것들입니다. 전부 쌓입니다.
        assert_eq!(
            send(&mut a, &db, &["HSET", "h", "a", "1", "b"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(send(&mut a, &db, &["PING", "a", "b"]), b"+QUEUED\r\n");
        assert_eq!(send(&mut a, &db, &["SET", "k", "v", "foo"]), b"+QUEUED\r\n");
        assert_eq!(send(&mut a, &db, &["INCRBY", "k", "abc"]), b"+QUEUED\r\n");
        assert_eq!(send(&mut a, &db, &["blpop", "q", "abc"]), b"+QUEUED\r\n");
        assert_eq!(
            send(&mut a, &db, &["EXEC"]),
            b"*5\r\n-ERR wrong number of arguments for 'hset' command\r\n-ERR wrong number of arguments for 'ping' command\r\n-ERR syntax error\r\n-ERR value is not an integer or out of range\r\n-ERR timeout is not a float or out of range\r\n"
        );
    }

    #[test]
    fn 쌓다가_모르는_커맨드나_인자_개수가_틀리면_exec는_execabort다() {
        let db = Db::default();
        let mut a = Transaction::default();
        let abort = b"-EXECABORT Transaction discarded because of previous errors.\r\n";

        send(&mut a, &db, &["MULTI"]);
        assert_eq!(
            send(&mut a, &db, &["SET", "k"]),
            b"-ERR wrong number of arguments for 'set' command\r\n"
        );
        // 깨진 뒤에도 계속 쌓기는 합니다.
        assert_eq!(send(&mut a, &db, &["SET", "k", "v"]), b"+QUEUED\r\n");
        assert_eq!(send(&mut a, &db, &["EXEC"]), abort);
        // 하나도 실행되지 않았습니다.
        assert_eq!(send(&mut a, &db, &["GET", "k"]), b"$-1\r\n");

        send(&mut a, &db, &["MULTI"]);
        assert_eq!(
            send(&mut a, &db, &["NOPE", "x"]),
            b"-ERR unknown command 'NOPE', with args beginning with: 'x' \r\n"
        );
        assert_eq!(send(&mut a, &db, &["EXEC"]), abort);

        // MULTI에 인자를 붙여도 인자 개수 에러라 깨집니다.
        send(&mut a, &db, &["MULTI"]);
        assert_eq!(
            send(&mut a, &db, &["MULTI", "x"]),
            b"-ERR wrong number of arguments for 'multi' command\r\n"
        );
        assert_eq!(send(&mut a, &db, &["EXEC"]), abort);

        // DISCARD하면 깨진 표시도 사라집니다.
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["NOPE"]);
        assert_eq!(send(&mut a, &db, &["DISCARD"]), b"+OK\r\n");
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["PING"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*1\r\n+PONG\r\n");
    }

    #[test]
    fn 트랜잭션_커맨드를_잘못_쓴_경우의_문구() {
        let db = Db::default();
        let mut a = Transaction::default();
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"-ERR EXEC without MULTI\r\n");
        assert_eq!(
            send(&mut a, &db, &["DISCARD"]),
            b"-ERR DISCARD without MULTI\r\n"
        );
        assert_eq!(
            send(&mut a, &db, &["MULTI", "x"]),
            b"-ERR wrong number of arguments for 'multi' command\r\n"
        );
        assert_eq!(
            send(&mut a, &db, &["WATCH"]),
            b"-ERR wrong number of arguments for 'watch' command\r\n"
        );
        // EXEC에 인자를 붙이면 MULTI 밖에서도 EXECABORT 모양입니다.
        let exec_x = b"-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command\r\n";
        assert_eq!(send(&mut a, &db, &["EXEC", "x"]), exec_x);
        // MULTI 안에서 EXEC x를 보내면 트랜잭션이 그 자리에서 끝납니다.
        send(&mut a, &db, &["MULTI"]);
        assert_eq!(send(&mut a, &db, &["EXEC", "x"]), exec_x);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"-ERR EXEC without MULTI\r\n");

        // 중첩 MULTI와 MULTI 안의 WATCH는 에러지만 트랜잭션은 안 깨집니다.
        send(&mut a, &db, &["MULTI"]);
        assert_eq!(
            send(&mut a, &db, &["MULTI"]),
            b"-ERR MULTI calls can not be nested\r\n"
        );
        assert_eq!(
            send(&mut a, &db, &["WATCH", "k"]),
            b"-ERR WATCH inside MULTI is not allowed\r\n"
        );
        send(&mut a, &db, &["SET", "k", "1"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*1\r\n+OK\r\n");
    }

    #[test]
    fn discard는_쌓인_것을_버린다() {
        let db = Db::default();
        let mut a = Transaction::default();
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["SET", "a", "1"]);
        assert_eq!(send(&mut a, &db, &["DISCARD"]), b"+OK\r\n");
        assert_eq!(send(&mut a, &db, &["GET", "a"]), b"$-1\r\n");
    }

    #[test]
    fn watch한_키를_다른_커넥션이_바꾸면_exec가_nil_배열이다() {
        // 로드맵의 S09 완료 기준입니다.
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        send(&mut a, &db, &["SET", "w", "1"]);
        assert_eq!(send(&mut a, &db, &["WATCH", "w"]), b"+OK\r\n");
        send(&mut b, &db, &["SET", "w", "2"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["SET", "w", "from-a"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*-1\r\n");
        // 실행되지 않았습니다. b가 쓴 값이 남아 있습니다.
        assert_eq!(send(&mut a, &db, &["GET", "w"]), b"$1\r\n2\r\n");
        // EXEC가 끝나면 WATCH는 풀립니다. 다시 하면 성공합니다.
        send(&mut b, &db, &["SET", "w", "3"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["GET", "w"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*1\r\n$1\r\n3\r\n");
    }

    #[test]
    fn 아무도_안_바꾸면_exec는_그대로_실행된다() {
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        send(&mut a, &db, &["SET", "w", "1"]);
        send(&mut a, &db, &["WATCH", "w"]);
        // 읽기만 한 건 바꾼 게 아닙니다.
        send(&mut b, &db, &["GET", "w"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["SET", "w", "in"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*1\r\n+OK\r\n");
        assert_eq!(send(&mut a, &db, &["GET", "w"]), b"$2\r\nin\r\n");
    }

    #[test]
    fn 자기가_바꿔도_exec는_깨진다() {
        let db = Db::default();
        let mut a = Transaction::default();
        send(&mut a, &db, &["WATCH", "w"]);
        send(&mut a, &db, &["SET", "w", "self"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["GET", "w"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*-1\r\n");
    }

    #[test]
    fn 없던_키가_생겼다_사라져도_바뀐_것이다() {
        // 버전을 키 값 옆(Entry)에 두면 지워질 때 같이 사라져서 이걸 못 잡습니다.
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        send(&mut a, &db, &["WATCH", "nx"]);
        send(&mut b, &db, &["SET", "nx", "1"]);
        send(&mut b, &db, &["DEL", "nx"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["GET", "nx"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*-1\r\n");
    }

    /// 다른 커넥션이 `write`를 보낸 뒤 `EXEC`가 깨지는지(true) 그대로인지(false)를 봅니다.
    fn breaks_exec(setup: &[&[&str]], write: &[&str]) -> bool {
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        for command in setup {
            send(&mut b, &db, command);
        }
        send(&mut a, &db, &["WATCH", write[1]]);
        send(&mut b, &db, write);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["PING"]);
        match send(&mut a, &db, &["EXEC"]).as_slice() {
            b"*-1\r\n" => true,
            b"*1\r\n+PONG\r\n" => false,
            other => panic!("모르는 응답: {:?}", String::from_utf8_lossy(other)),
        }
    }

    #[test]
    fn 실제로_바꾼_쓰기만_exec를_깬다() {
        let string: &[&[&str]] = &[&["SET", "k", "1"]];
        let list: &[&[&str]] = &[&["RPUSH", "k", "a"]];
        let hash: &[&[&str]] = &[&["HSET", "k", "f", "1"]];
        // 진짜 Redis에서 깨진 것
        assert!(breaks_exec(string, &["SET", "k", "2"]));
        assert!(
            breaks_exec(string, &["SET", "k", "1"]),
            "같은 값이어도 깨집니다"
        );
        assert!(breaks_exec(string, &["SET", "k", "3", "XX"]));
        assert!(breaks_exec(string, &["DEL", "k"]));
        assert!(breaks_exec(string, &["EXPIRE", "k", "100"]));
        assert!(breaks_exec(string, &["EXPIRE", "k", "0"]));
        assert!(breaks_exec(
            &[&["SET", "k", "1", "EX", "100"]],
            &["PERSIST", "k"]
        ));
        assert!(breaks_exec(string, &["INCR", "k"]));
        assert!(breaks_exec(&[], &["INCRBY", "k", "5"]));
        assert!(breaks_exec(&[], &["RPUSH", "k", "x"]));
        assert!(breaks_exec(list, &["LPOP", "k"]));
        assert!(breaks_exec(list, &["BLPOP", "k", "0"]));
        assert!(
            breaks_exec(hash, &["HSET", "k", "f", "1"]),
            "같은 값이어도 깨집니다"
        );
        assert!(breaks_exec(hash, &["HDEL", "k", "f"]));
        assert!(breaks_exec(hash, &["HINCRBY", "k", "f", "1"]));
        // 진짜 Redis에서 안 깨진 것: 실패했거나 아무것도 안 바뀐 쓰기
        assert!(!breaks_exec(string, &["SET", "k", "3", "NX"]));
        assert!(!breaks_exec(&[], &["DEL", "k"]));
        assert!(!breaks_exec(string, &["PERSIST", "k"]));
        assert!(!breaks_exec(&[], &["EXPIRE", "k", "100"]));
        assert!(!breaks_exec(string, &["LPUSH", "k", "x"]), "WRONGTYPE");
        assert!(!breaks_exec(&[], &["LPOP", "k"]));
        assert!(!breaks_exec(hash, &["HDEL", "k", "nope"]));
        assert!(!breaks_exec(hash, &["HINCRBY", "k", "f", "x"]));
        assert!(!breaks_exec(&[&["SET", "k", "abc"]], &["INCR", "k"]));
        assert!(!breaks_exec(string, &["GET", "k"]));
    }

    #[test]
    fn 만료만으로는_exec가_깨지지_않는다() {
        // 진짜 Redis 8.10.2에서 확인했습니다. 만료된 뒤 누가 새로 쓰면 그때는 깨집니다.
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        let start = Instant::now();
        let later = start + Duration::from_millis(300);
        send_at(&mut a, &db, start, &["SET", "t", "v", "PX", "100"]);
        send_at(&mut a, &db, start, &["WATCH", "t"]);
        // 읽다가 만료로 지워지고, 저장소 전체를 훑는 쪽에서도 지워집니다.
        send_at(&mut b, &db, later, &["GET", "t"]);
        db.lock().remove_expired(later);
        send_at(&mut a, &db, later, &["MULTI"]);
        send_at(&mut a, &db, later, &["PING"]);
        assert_eq!(send_at(&mut a, &db, later, &["EXEC"]), b"*1\r\n+PONG\r\n");

        send_at(&mut a, &db, start, &["SET", "t", "v", "PX", "100"]);
        send_at(&mut a, &db, start, &["WATCH", "t"]);
        send_at(&mut b, &db, later, &["SET", "t", "new"]);
        send_at(&mut a, &db, later, &["MULTI"]);
        send_at(&mut a, &db, later, &["PING"]);
        assert_eq!(send_at(&mut a, &db, later, &["EXEC"]), b"*-1\r\n");
    }

    #[test]
    fn discard도_watch를_푼다() {
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        send(&mut a, &db, &["WATCH", "w"]);
        send(&mut b, &db, &["SET", "w", "3"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["DISCARD"]);
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["GET", "w"]);
        assert_eq!(send(&mut a, &db, &["EXEC"]), b"*1\r\n$1\r\n3\r\n");
        assert_eq!(db.lock().watched_count(), 0);
    }

    #[test]
    fn 같은_키를_여러_번_watch해도_한_번이고_끊기면_기록이_남지_않는다() {
        let db = Db::default();
        let (mut a, mut b) = (Transaction::default(), Transaction::default());
        send(&mut a, &db, &["WATCH", "w", "w"]);
        send(&mut a, &db, &["WATCH", "w", "x"]);
        send(&mut b, &db, &["WATCH", "w"]);
        assert_eq!(db.lock().watched_count(), 2);
        // a가 끊겨도 b가 보는 w는 남아 있어야 합니다.
        a.close(&db);
        assert_eq!(db.lock().watched_count(), 1);
        send(&mut a, &db, &["SET", "w", "9"]);
        send(&mut b, &db, &["MULTI"]);
        send(&mut b, &db, &["PING"]);
        assert_eq!(send(&mut b, &db, &["EXEC"]), b"*-1\r\n");
        assert_eq!(db.lock().watched_count(), 0);
    }

    #[test]
    fn exec_안의_blpop은_기다리지_않고_명단에도_안_올라간다() {
        let db = Db::default();
        let mut a = Transaction::default();
        send(&mut a, &db, &["MULTI"]);
        send(&mut a, &db, &["BLPOP", "empty", "0"]);
        send(&mut a, &db, &["RPUSH", "q2", "x"]);
        send(&mut a, &db, &["BLPOP", "q2", "0"]);
        assert_eq!(
            send(&mut a, &db, &["EXEC"]),
            b"*3\r\n*-1\r\n:1\r\n*2\r\n$2\r\nq2\r\n$1\r\nx\r\n"
        );
        assert_eq!(db.lock().waiter_count(), 0);
    }

    #[test]
    fn exec_안에서_넣은_값은_exec가_끝난_뒤_남은_것만_대기자에게_간다() {
        let db = Db::default();
        let mut a = Transaction::default();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let mut w = Transaction::default();
                send(&mut w, &db, &["BLPOP", "q", "0"])
            });
            while db.lock().waiter_count() == 0 {
                std::thread::yield_now();
            }
            send(&mut a, &db, &["MULTI"]);
            send(&mut a, &db, &["RPUSH", "q", "x"]);
            send(&mut a, &db, &["LPOP", "q"]);
            send(&mut a, &db, &["RPUSH", "q", "y", "z"]);
            // 대기자가 있어도 EXEC 안의 LPOP이 x를 가져갑니다. 대기자는 EXEC 뒤에 y를 받습니다.
            assert_eq!(
                send(&mut a, &db, &["EXEC"]),
                b"*3\r\n:1\r\n$1\r\nx\r\n:2\r\n"
            );
            assert_eq!(
                waiter.join().unwrap(),
                b"*2\r\n$1\r\nq\r\n$1\r\ny\r\n".to_vec()
            );
        });
        assert_eq!(
            send(&mut a, &db, &["LRANGE", "q", "0", "-1"]),
            b"*1\r\n$1\r\nz\r\n"
        );
    }

    #[test]
    fn 키_여럿을_기다리면_exec_뒤에_자기가_적은_키_순서로_받는다() {
        let db = Db::default();
        let mut a = Transaction::default();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let mut w = Transaction::default();
                send(&mut w, &db, &["BLPOP", "q6", "q5", "0"])
            });
            while db.lock().waiter_count() == 0 {
                std::thread::yield_now();
            }
            send(&mut a, &db, &["MULTI"]);
            send(&mut a, &db, &["RPUSH", "q5", "five"]);
            send(&mut a, &db, &["RPUSH", "q6", "six"]);
            assert_eq!(send(&mut a, &db, &["EXEC"]), b"*2\r\n:1\r\n:1\r\n");
            // 값은 q5에 먼저 들어왔지만, 대기자가 q6을 앞에 적어서 q6에서 받습니다.
            assert_eq!(
                waiter.join().unwrap(),
                b"*2\r\n$2\r\nq6\r\n$3\r\nsix\r\n".to_vec()
            );
        });
        assert_eq!(
            send(&mut a, &db, &["LRANGE", "q5", "0", "-1"]),
            b"*1\r\n$4\r\nfive\r\n"
        );
        assert_eq!(send(&mut a, &db, &["EXISTS", "q6"]), b":0\r\n");
    }
}
