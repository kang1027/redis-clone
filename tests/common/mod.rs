//! 서버를 띄우고 진짜 소켓으로 붙는 테스트들이 같이 쓰는 도우미입니다.
//! `tests/` 아래 파일은 각자 따로 컴파일되는 테스트 프로그램이라, 같이 쓸 코드는 이 폴더에 둡니다.

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// 테스트들은 스레드로 동시에 돕니다. 포트 번호를 하나씩 올려 가며 나눠 줘서, 두 테스트가 같은 포트를 집지 않게 합니다.
static NEXT_PORT: AtomicU16 = AtomicU16::new(26380);

/// 테스트마다 서버를 하나씩 따로 띄웁니다. 테스트가 끝나면(실패해도) `drop`에서 끕니다.
pub struct Server {
    child: Child,
    port: u16,
}

impl Server {
    pub fn start() -> Server {
        let give_up = Instant::now() + Duration::from_secs(10);
        loop {
            let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
            let child = Command::new(env!("CARGO_BIN_EXE_redis-clone"))
                .args(["--port", &port.to_string()])
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let mut server = Server { child, port };
            // 붙을 수 있을 때까지 기다립니다. 그 포트를 다른 프로그램이 쓰고 있으면 서버가 바로 꺼지므로,
            // 그때는 다음 번호로 다시 띄웁니다. (꺼진 서버는 `server`가 사라질 때 `drop`에서 정리됩니다)
            loop {
                assert!(Instant::now() < give_up, "서버가 뜨지 않았습니다");
                if server.child.try_wait().unwrap().is_some() {
                    break;
                }
                if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    return server;
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    pub fn connect(&self) -> Client {
        let stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        Client { stream }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub struct Client {
    stream: TcpStream,
}

impl Client {
    /// 명령 여러 개를 한 번의 write로 붙여 보냅니다(파이프라이닝).
    pub fn send(&mut self, commands: &[&[&str]]) {
        let mut bytes = Vec::new();
        for command in commands {
            bytes.extend_from_slice(format!("*{}\r\n", command.len()).as_bytes());
            for part in *command {
                bytes.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
            }
        }
        self.stream.write_all(&bytes).unwrap();
    }

    /// `expected`와 같은 길이만큼 읽어서 비교합니다. 2초 안에 안 오면 실패입니다.
    pub fn expect(&mut self, expected: &[u8]) {
        self.stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut actual = vec![0u8; expected.len()];
        if let Err(error) = self.stream.read_exact(&mut actual) {
            panic!(
                "{:?} 을(를) 기다렸는데 못 받았습니다: {error}",
                String::from_utf8_lossy(expected)
            );
        }
        assert_eq!(
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(expected)
        );
    }

    /// `wait` 동안 아무 응답도 오지 않아야 합니다. 아직 자고 있다는 뜻입니다.
    pub fn expect_nothing(&mut self, wait: Duration) {
        self.stream.set_read_timeout(Some(wait)).unwrap();
        let mut byte = [0u8; 1];
        match self.stream.read(&mut byte) {
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            other => panic!("아무것도 안 와야 하는데 왔습니다: {other:?} {byte:?}"),
        }
    }
}
