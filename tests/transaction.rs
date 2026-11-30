//! 진짜 소켓으로 서버에 붙어서 보는 S09 테스트입니다.
//!
//! `MULTI`부터 `EXEC`까지는 한 커넥션 안의 상태라, 한 줄마다 redis-cli를 새로 띄우는 difftest로는 못 봅니다.
//! 기대하는 바이트는 전부 진짜 Redis 8.10.2에 같은 순서로 보내서 받은 값입니다.

mod common;

use std::thread;
use std::time::Duration;

use common::Server;

#[test]
fn watch한_키를_다른_손님이_바꾸면_exec가_nil_배열이다() {
    // 로드맵 S09의 완료 기준입니다.
    let server = Server::start();
    let (mut a, mut b) = (server.connect(), server.connect());

    a.send(&[&["SET", "stock", "10"], &["WATCH", "stock"]]);
    a.expect(b"+OK\r\n+OK\r\n");
    b.send(&[&["DECR", "stock"]]);
    b.expect(b":9\r\n");
    // a는 9를 봤다고 생각하고 1을 빼려 하지만, 그 사이 b가 바꿔서 실행되지 않습니다.
    a.send(&[&["MULTI"], &["DECR", "stock"], &["EXEC"]]);
    a.expect(b"+OK\r\n+QUEUED\r\n*-1\r\n");
    a.send(&[&["GET", "stock"]]);
    a.expect(b"$1\r\n9\r\n");
}

#[test]
fn 아무도_안_건드리면_exec가_실행되고_결과를_배열로_받는다() {
    let server = Server::start();
    let (mut a, mut b) = (server.connect(), server.connect());

    a.send(&[
        &["SET", "stock", "10"],
        &["WATCH", "stock"],
        &["GET", "stock"],
    ]);
    a.expect(b"+OK\r\n+OK\r\n$2\r\n10\r\n");
    // 읽기만 한 다른 손님은 EXEC를 깨지 않습니다.
    b.send(&[&["GET", "stock"]]);
    b.expect(b"$2\r\n10\r\n");
    a.send(&[&["MULTI"], &["DECR", "stock"], &["GET", "stock"], &["EXEC"]]);
    a.expect(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:9\r\n$1\r\n9\r\n");
}

#[test]
fn 쌓는_동안에는_다른_손님에게_아무것도_안_보인다() {
    let server = Server::start();
    let (mut a, mut b) = (server.connect(), server.connect());

    a.send(&[&["MULTI"], &["SET", "k", "v"], &["RPUSH", "q", "x"]]);
    a.expect(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n");
    b.send(&[&["EXISTS", "k", "q"]]);
    b.expect(b":0\r\n");
    a.send(&[&["EXEC"]]);
    a.expect(b"*2\r\n+OK\r\n:1\r\n");
    b.send(&[&["EXISTS", "k", "q"]]);
    b.expect(b":2\r\n");
}

#[test]
fn exec_안에서_넣은_값은_exec가_끝난_뒤에_대기자에게_간다() {
    let server = Server::start();
    let (mut waiter, mut a) = (server.connect(), server.connect());

    waiter.send(&[&["BLPOP", "q", "0"]]);
    // 서버가 BLPOP을 받아 명단에 올릴 시간을 줍니다. 소켓 밖에서는 명단을 볼 수 없어서 sleep을 씁니다.
    thread::sleep(Duration::from_millis(150));
    // EXEC 안에서 넣고 바로 뺐으므로 대기자는 아무것도 못 받습니다. 넣자마자 넘기면 x를 받습니다.
    a.send(&[&["MULTI"], &["RPUSH", "q", "x"], &["LPOP", "q"], &["EXEC"]]);
    a.expect(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n$1\r\nx\r\n");
    waiter.expect_nothing(Duration::from_millis(200));
    // 남는 값이 있으면 EXEC가 끝난 뒤 받습니다.
    a.send(&[&["MULTI"], &["RPUSH", "q", "y", "z"], &["EXEC"]]);
    a.expect(b"+OK\r\n+QUEUED\r\n*1\r\n:2\r\n");
    waiter.expect(b"*2\r\n$1\r\nq\r\n$1\r\ny\r\n");
    a.send(&[&["LRANGE", "q", "0", "-1"]]);
    a.expect(b"*1\r\n$1\r\nz\r\n");
}

#[test]
fn watch하던_손님이_끊겨도_다른_손님의_watch는_그대로다() {
    let server = Server::start();
    let (mut a, mut b, mut c) = (server.connect(), server.connect(), server.connect());

    a.send(&[&["WATCH", "k"]]);
    a.expect(b"+OK\r\n");
    b.send(&[&["WATCH", "k"]]);
    b.expect(b"+OK\r\n");
    drop(a);
    // a가 끊기면서 기록을 지울 때 b 몫까지 지우면, 이 SET 뒤에도 b의 EXEC가 실행됩니다.
    thread::sleep(Duration::from_millis(100));
    c.send(&[&["SET", "k", "changed"]]);
    c.expect(b"+OK\r\n");
    b.send(&[&["MULTI"], &["PING"], &["EXEC"]]);
    b.expect(b"+OK\r\n+QUEUED\r\n*-1\r\n");
}
