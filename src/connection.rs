//! 커넥션 하나를 맡아 읽고, 명령을 처리하고, 응답을 씁니다.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

use crate::command::Outcome;
use crate::db::Db;
use crate::reply::error_reply;
use crate::resp::{Parsed, parse_command};
use crate::transaction::Transaction;

/// 커넥션 하나가 들고 다니는 상태입니다.
pub struct Connection {
    stream: TcpStream,
    // 읽은 바이트를 모아두는 버퍼입니다.
    // TCP는 메시지 단위가 아니라 바이트 흐름이라, 명령 하나가 여러 번에 나눠 도착할 수 있습니다.
    buffer: Vec<u8>,
    // 모든 커넥션이 같은 저장소 하나를 가리킵니다. 커넥션마다 따로 두면 다른 커넥션의 SET이 안 보입니다.
    db: Arc<Db>,
    // `MULTI`로 쌓은 명령과 `WATCH`한 키입니다. 저장소와 달리 커넥션마다 따로입니다.
    transaction: Transaction,
}

impl Connection {
    pub fn new(stream: TcpStream, db: Arc<Db>) -> Self {
        Connection {
            stream,
            buffer: Vec::new(),
            db,
            transaction: Transaction::default(),
        }
    }

    /// 상대가 연결을 닫거나 프로토콜 에러가 날 때까지 읽고, 처리하고, 응답합니다.
    pub fn run(&mut self) {
        loop {
            match self.read_more() {
                Ok(0) => return, // 상대가 연결을 닫았습니다
                Ok(_) => {}
                Err(error) => {
                    eprintln!("읽지 못했습니다: {error}");
                    return;
                }
            }

            let (replies, fatal) = self.process_buffer();

            // 응답이 비어 있으면(빈 배열, 빈 인라인 줄) write_all 은 아무것도 하지 않습니다.
            if let Err(error) = self.stream.write_all(&replies) {
                eprintln!("쓰지 못했습니다: {error}");
                return;
            }

            if fatal {
                return;
            }
        }
    }

    /// 소켓에서 한 번 읽어 버퍼 뒤에 붙입니다. 읽은 바이트 수가 0이면 상대가 연결을 닫은 것입니다.
    fn read_more(&mut self) -> std::io::Result<usize> {
        let mut chunk = [0u8; 1024];
        let read = self.stream.read(&mut chunk)?;
        self.buffer.extend_from_slice(&chunk[..read]);
        Ok(read)
    }

    /// 버퍼에 명령이 여러 개 쌓여 있을 수 있습니다(파이프라이닝).
    /// 꺼낼 수 있는 만큼 모두 처리하고, 모은 응답과 "연결을 끊어야 하는가"를 돌려줍니다.
    fn process_buffer(&mut self) -> (Vec<u8>, bool) {
        let mut replies = Vec::new();
        let mut cursor = 0;
        let mut fatal = false;

        loop {
            match parse_command(&self.buffer[cursor..]) {
                Parsed::Complete(command, consumed) => {
                    cursor += consumed;
                    // 시각은 명령마다 한 번 잽니다. 진짜 Redis도 명령 하나 안에서는 같은 시각을 씁니다.
                    // `self.transaction`(고침)과 `self.db`(읽기)는 서로 다른 필드라 동시에 빌릴 수 있습니다.
                    match self.transaction.handle(command, &self.db, Instant::now()) {
                        Outcome::Reply(reply) => replies.extend_from_slice(&reply),
                        Outcome::Block(blocked) => {
                            // 자기 전에, 앞 명령들의 응답부터 보냅니다. 안 그러면 `PING`과 `BLPOP q 0`을
                            // 붙여 보낸 클라이언트가 PONG을 값이 올 때까지 못 받습니다.
                            if let Err(error) = self.stream.write_all(&replies) {
                                eprintln!("쓰지 못했습니다: {error}");
                                blocked.cancel(&self.db);
                                replies.clear();
                                fatal = true;
                                break;
                            }
                            replies.clear();
                            // 이 커넥션의 스레드만 잡니다. 저장소 락은 잡고 있지 않아서 다른 커넥션은 계속 처리됩니다.
                            replies.extend_from_slice(&blocked.wait(&self.db));
                        }
                    }
                }
                // 뒷부분이 아직 안 왔습니다. 더 읽습니다.
                Parsed::Incomplete => break,
                // 프로토콜 에러는 문구를 보낸 뒤 연결을 끊습니다.
                // 커맨드 에러(모르는 커맨드, 인자 개수)와 달리 복구할 수 없기 때문입니다.
                Parsed::Error(error) => {
                    replies.extend_from_slice(&error_reply(&error.message()));
                    fatal = true;
                    break;
                }
            }
        }

        // 명령마다 당기지 않고, 이번에 처리한 만큼 한 번만 당깁니다.
        self.buffer.drain(..cursor);

        (replies, fatal)
    }
}

/// 커넥션이 사라질 때 저절로 불립니다. `run`이 어느 길로 끝나든(상대가 닫음, 읽기 실패, 프로토콜 에러) 여기를 지납니다.
/// `WATCH` 기록을 안 지우면, 끊긴 커넥션이 보던 키가 저장소에 영영 남습니다.
impl Drop for Connection {
    fn drop(&mut self) {
        self.transaction.close(&self.db);
    }
}
