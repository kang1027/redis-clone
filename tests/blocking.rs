//! 진짜 소켓으로 서버에 붙어서 보는 S07 테스트입니다.
//!
//! `scripts/difftest.sh`는 한 줄마다 redis-cli를 새로 띄워서 손님이 늘 하나입니다.
//! 기다리는 손님과 넣는 손님이 따로 있어야 하는 장면은 여기서 봅니다.
//! 기대하는 바이트는 전부 진짜 Redis 8.10.2에 같은 순서로 보내서 받은 값입니다.

mod common;

use std::thread;
use std::time::{Duration, Instant};

use common::Server;

/// 서버가 BLPOP을 받아 명단에 올릴 시간을 줍니다. 소켓 밖에서는 명단을 볼 수 없어서 여기서만 sleep을 씁니다.
fn let_it_block() {
    thread::sleep(Duration::from_millis(150));
}

#[test]
fn 기다리던_손님이_넣자마자_받고_먼저_온_손님이_먼저_받는다() {
    let server = Server::start();
    let (mut a, mut b, mut c) = (server.connect(), server.connect(), server.connect());

    a.send(&[&["BLPOP", "q", "0"]]);
    let_it_block();
    b.send(&[&["BLPOP", "q", "0"]]);
    let_it_block();

    c.send(&[&["RPUSH", "q", "one"]]);
    c.expect(b":1\r\n");
    a.expect(b"*2\r\n$1\r\nq\r\n$3\r\none\r\n");
    b.expect_nothing(Duration::from_millis(200));

    c.send(&[&["RPUSH", "q", "two"]]);
    c.expect(b":1\r\n");
    b.expect(b"*2\r\n$1\r\nq\r\n$3\r\ntwo\r\n");
}

#[test]
fn 한_손님이_자는_동안_다른_손님은_막히지_않는다() {
    // 락을 쥔 채로 자면 여기서 SET의 응답이 오지 않습니다.
    let server = Server::start();
    let (mut sleeper, mut other) = (server.connect(), server.connect());

    sleeper.send(&[&["BLPOP", "q", "0"]]);
    let_it_block();
    other.send(&[&["SET", "k", "v"], &["GET", "k"], &["LLEN", "q"]]);
    other.expect(b"+OK\r\n$1\r\nv\r\n:0\r\n");
    sleeper.expect_nothing(Duration::from_millis(100));
}

#[test]
fn 시간이_다_되면_nil_배열을_받고_그_뒤에_넣은_값은_남는다() {
    let server = Server::start();
    let (mut waiter, mut pusher) = (server.connect(), server.connect());

    let start = Instant::now();
    waiter.send(&[&["BLPOP", "q", "0.3"]]);
    waiter.expect(b"*-1\r\n");
    assert!(start.elapsed() >= Duration::from_millis(300));

    pusher.send(&[&["RPUSH", "q", "late"], &["LRANGE", "q", "0", "-1"]]);
    pusher.expect(b":1\r\n*1\r\n$4\r\nlate\r\n");
}

#[test]
fn 자기_전에_앞_명령의_응답부터_보낸다() {
    let server = Server::start();
    let (mut waiter, mut pusher) = (server.connect(), server.connect());

    // PING과 BLPOP을 붙여 보내도 PONG은 바로 옵니다
    waiter.send(&[&["PING"], &["BLPOP", "q", "0"], &["ECHO", "after"]]);
    waiter.expect(b"+PONG\r\n");
    // BLPOP 뒤에 붙여 보낸 명령은 깨어난 다음에 처리됩니다
    waiter.expect_nothing(Duration::from_millis(200));

    pusher.send(&[&["LPUSH", "q", "job"]]);
    pusher.expect(b":1\r\n");
    waiter.expect(b"*2\r\n$1\r\nq\r\n$3\r\njob\r\n$5\r\nafter\r\n");
}

#[test]
fn 넣은_값은_붙여_보낸_다음_명령보다_대기자가_먼저_받는다() {
    let server = Server::start();
    let (mut waiter, mut pusher) = (server.connect(), server.connect());

    waiter.send(&[&["BRPOP", "q1", "q2", "0"]]);
    let_it_block();
    pusher.send(&[
        &["RPUSH", "q2", "a", "b", "c"],
        &["LPOP", "q2"],
        &["LPOP", "q2"],
        &["LPOP", "q2"],
        &["EXISTS", "q2"],
    ]);
    // 응답은 넣은 직후의 길이 3이고, 대기자가 뒤에서 c를 가져가서 세 번째 LPOP은 nil입니다
    pusher.expect(b":3\r\n$1\r\na\r\n$1\r\nb\r\n$-1\r\n:0\r\n");
    waiter.expect(b"*2\r\n$2\r\nq2\r\n$1\r\nc\r\n");
}
