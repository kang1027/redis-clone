# S08 Hash — kdh

- 구현 브랜치: `kdh/s08-hash` (main `69dcf0e` 위에서 시작, 로컬). main에 `593d697`으로 반영했습니다
- 걸린 시간: S08~S10을 한 대화에서 이어서 했습니다. S08 커밋은 11/28 00:03입니다. 그 전에 정답지 Redis에 해시 커맨드를 보내서 응답을 받아 두는 데 시간을 더 썼습니다

## 1. 무엇을 만들었나

커맨드 5개보다 **값 안에 또 자료구조가 들어가는 것**이 본론입니다. S06 리스트는 원소가 한 줄로 서 있었고, 해시는 "필드 → 값" 짝이 줄로 서 있습니다.

| 항목 | 내용 |
| --- | --- |
| `HSET key field value [field value ...]` | 짝을 인자 순서대로 씁니다. 응답은 **새로 생긴** 필드 수입니다. 있던 필드는 값만 바뀌고 세지 않습니다 |
| `HGET key field` | 값입니다. 없는 키나 없는 필드는 `$-1`입니다 |
| `HGETALL key` | 필드, 값, 필드, 값… 순서의 배열입니다. 없는 키는 `*0`입니다. **순서는 넣은 순서입니다** |
| `HDEL key field [field ...]` | 지운 필드 수입니다. 마지막 필드를 지우면 키도 사라집니다 |
| `HINCRBY key field delta` | 필드 값을 정수로 더합니다. 없으면 0에서 시작합니다. 값이 정수가 아니면 `ERR hash value is not an integer`이고, 이 문구는 `INCR`과 다릅니다 |
| 타입이 다를 때 | 문자열·리스트 키에 해시 커맨드, 해시 키에 `GET`/`LPUSH`/`INCR` 모두 WRONGTYPE입니다. `SET`은 해시를 그대로 덮어씁니다 |
| TTL | 필드를 고쳐도 키의 TTL은 그대로입니다 |

- 스펙: https://redis.io/docs/latest/commands/hset/ · https://redis.io/docs/latest/commands/hgetall/ · https://redis.io/docs/latest/commands/hdel/ · https://redis.io/docs/latest/commands/hincrby/
- 정답지 Redis: 8.10.2

**빼기로 한 것:** `HMSET`, `HMGET`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSETNX`, `HINCRBYFLOAT`, `HSTRLEN`, `HSCAN`, `HRANDFIELD`, 필드별 TTL(`HEXPIRE` 계열), 필드가 많아지면 저장 방식을 바꾸는 것(아래 9번), `TYPE`(S10). **이번에는 구현 전에 사람에게 확인받지 않았습니다.** "8 9 10 전부 추천안으로 진행"이라는 요청이라, AI가 로드맵의 5개만 만들기로 정하고 이 문서에 적었습니다.

## 2. 설계 선택

| 갈림길 | 고른 것 | 이유 | 버린 것 |
| --- | --- | --- | --- |
| 해시를 무엇으로 만들지 (토론 주제) | `Vec<(필드, 값)>`. 넣은 순서대로 줄 세우고 필드는 앞에서부터 찾음 | **완료 기준이 순서입니다.** 정답지에 `HSET h b 1 a 2 c 3` 뒤 `HGETALL`을 보내면 b, a, c 순서로 나옵니다. 있던 필드를 고치면 자리 그대로, 지우면 뒤가 당겨지고, 다시 넣으면 맨 뒤입니다. 진짜 Redis도 필드가 적으면(512개, 64바이트 이하) 이렇게 한 줄(listpack)로 저장해서 생기는 순서입니다. 그 조건 안에서는 바이트까지 똑같이 나옵니다 | **`HashMap`**: 찾기는 제일 빠르지만 꺼내는 순서가 섞여서 필드가 2개 이상인 `HGETALL`이 전부 정답지와 다릅니다. 완료 기준을 못 맞춥니다. **작으면 `Vec`, 크면 `HashMap`(진짜 Redis 방식)**: 크기와 상관없이 빠르지만, 바뀐 뒤 순서는 진짜 Redis 해시 테이블 순서라 어차피 못 맞춥니다. 지금 드는 코드가 두 배입니다. **`indexmap` crate**: 순서와 속도 둘 다 되지만 새 의존성이고, 지우는 순서 규칙까지 맞는지 따로 봐야 합니다 |
| 필드를 지우는 방법 | `Vec::remove` (뒤 칸을 한 칸씩 당김) | 순서를 지킵니다. `HDEL h b` 뒤 `HGETALL`이 정답지와 같습니다 | `swap_remove`: 맨 끝 칸을 빈자리로 옮겨서 더 빠르지만 순서가 바뀝니다. 단위 테스트가 이 차이를 잡습니다 |
| 값 타입에 넣는 방법 | `Value::Hash(Vec<(Vec<u8>, Vec<u8>)>)`, `as_hash` helper | S06에서 적어 둔 대로입니다. 갈래를 하나 더하자 `as_string`/`as_list`의 `match`가 컴파일 에러를 내서, 해시를 만났을 때 WRONGTYPE이라는 걸 그 자리에서 정했습니다 | 타입마다 맵 따로: S06에서 버린 이유 그대로입니다 |
| `HSET`의 짝이 안 맞을 때 (`HSET h a 1 b`) | 인자 개수 에러 | 정답지 문구가 그렇습니다 | syntax error: 문구가 다릅니다 |
| `HINCRBY`의 두 숫자 에러 | 인자가 숫자가 아니면 `NotInteger`(parse에서), 저장된 값이 숫자가 아니면 새 `HashValueNotInteger`(execute에서) | 정답지가 문구를 나눕니다. S06처럼 인자 에러가 타입 에러보다 먼저입니다(`HINCRBY 문자열키 f x` → not an integer) | 하나로 합치기: 문구가 다릅니다 |

전부 AI가 정했습니다. 맨 위 갈림길은 원래 사람에게 물을 자리인데, 요청이 "추천안으로 진행"이라 AI가 추천을 그대로 골랐습니다. 반박 환영입니다.

**물었다면 냈을 추천 근거** (CLAUDE.md의 네 가지)

1. 트레이드오프: `Vec`은 지금 드는 비용이 제일 적고(새 개념 거의 없음, 표준 라이브러리), 나중 비용은 필드가 많을 때 느린 것입니다. `HashMap`은 지금 완료 기준을 못 맞춥니다. 전환식은 지금 코드가 두 배이고, 나중 비용은 적습니다
2. 추천: `Vec`. 이번 세션의 완료 기준을 맞추는 유일한 무의존성 선택지입니다
3. 뒤집을 조건: 필드가 수천 개인 해시를 다루게 되면 512개를 넘을 때 `HashMap`으로 바꿉니다(진짜 Redis 방식). 아래 9번의 O(n²) 문제가 그 신호입니다
4. 새 Rust 개념: 튜플의 `Vec`과 `.1` 필드 접근, `iter().position`, `remove`와 `swap_remove`의 차이

**뒤집을 조건**
- 해시 자료구조: 필드가 512개를 넘거나 값이 64바이트를 넘는 해시를 진짜로 다루면 전환식으로 갑니다. 그 위에서는 어차피 진짜 Redis 순서와 다르기 때문에, 순서를 포기하고 속도를 고르는 게 맞습니다
- 백그라운드 보안 리뷰가 "필드가 아주 많으면 `HSET` 한 번이 O(n²)이고 그동안 전역 락을 쥔다"고 짚었습니다. 맞는 지적이고, 위 조건과 같은 이유로 지금은 안 고쳤습니다

## 3. AI를 어떻게 썼나

- **첫 프롬프트:** "8 9 10 전부 추천안으로 진행하고 아티팩트로 관련해서 eli5 로 설명자료 만드삼 인터렉티브함이 있으면 좋아 과정등에 대해"
- **AI가 먼저 한 것:** 구현 전에 정답지(8.10.2)에 해시 커맨드 60여 개를 보내서 순서, 문구, 개수 세는 규칙을 받아 뒀습니다. 값을 65바이트로 넣으면 `HGETALL` 순서가 바뀌는 것도 이때 봤고, `CONFIG GET hash-max-listpack-*`로 경계(512, 64)를 확인했습니다
- **AI가 정한 것:** 2번 표 전부
- **AI 제안 중 거절한 것:** 없습니다
- **AI가 틀린 것:** 처음 코드는 `args.len() % 2 == 0`이라 clippy가 `is_multiple_of`를 쓰라고 막았습니다. 동작은 같습니다
- **이해하지 못한 채 넘어간 코드:** 아직 코드를 직접 읽지 않았습니다. 발표 전에 따라가 볼 곳에 AI가 적어 준 답을 붙였습니다. 답이 맞는지는 코드를 따라가며 확인해야 합니다
  - `set_fields`의 `Some(index) => fields[index].1 = value`
    - 답: `fields[index]`는 `(필드, 값)` 튜플이고 `.1`은 그 두 번째 칸, 즉 값입니다. 튜플을 통째로 바꾸지 않고 값 칸만 새 `Vec`으로 갈아 끼웁니다. 필드 이름과 자리는 그대로라 순서가 안 바뀝니다
  - `parse_hset`의 `while let (Some(field), Some(value)) = (args.next(), args.next())`
    - 답: 오른쪽은 반복자에서 두 개를 꺼내 튜플로 묶은 것입니다. 둘 다 `Some`이면 한 쌍을 얻고, 하나라도 `None`이면 반복을 끝냅니다. 바로 위에서 인자 개수가 홀수인지 확인해서, 값이 모자라는 쌍은 생기지 않습니다
  - `Command::HSet`의 `Some(entry) => { let added = set_fields(as_hash(&mut entry.value)?, pairs); entries.touch(&key); added }` (S09에서 `touch`가 붙었습니다)
    - 답: `as_hash`는 저장소 안 해시를 가리키는 `&mut`를 돌려줘서, `set_fields`가 고치는 게 곧 저장소입니다. 그 빌림은 `set_fields`가 끝나면 다 쓴 것이라, 다음 줄에서 `entries`를 다시 빌릴 수 있습니다(S06에서 물었던 "마지막으로 쓰는 줄까지" 규칙)
- **AI 없이 결정한 것:** S08~S10을 한 번에 하기, 설계는 추천안으로 하기
- **8번은 아직 비어 있습니다.** 세션 직전에 다른 사람 자료를 읽고 채웁니다

## 4. 내가 추가한 테스트 케이스

`tests/cases/08-hash.txt` (주석 뺀 것, 83줄). 키 이름은 전부 `h8:`로 시작합니다.

```
HSET h8:u name kim age 30 city seoul
HGETALL h8:u
HGET h8:u age
HGET h8:u nope
HSET h8:u age 31 job dev
HGETALL h8:u
HDEL h8:u name
HGETALL h8:u
HSET h8:u name lee
HGETALL h8:u
HDEL h8:u age age nope
HDEL h8:u nope
HGETALL h8:u
HSET h8:d x 1 x 2
HGET h8:d x
HDEL h8:d x
EXISTS h8:d
HGETALL h8:d
HGETALL h8:none
HGET h8:none f
HDEL h8:none f
EXISTS h8:none
HINCRBY h8:n hits 5
HINCRBY h8:n hits -7
HINCRBY h8:n hits 0
HINCRBY h8:n new 1
HGETALL h8:n
HINCRBY h8:n hits abc
HINCRBY h8:n hits 1.5
HINCRBY h8:n hits 9223372036854775808
HSET h8:n big 9223372036854775807
HINCRBY h8:n big 1
HINCRBY h8:n big -1
HSET h8:n neg -9223372036854775808
HINCRBY h8:n neg -1
HSET h8:n word hello plus +5 zero 010 empty ""
HINCRBY h8:n word 1
HINCRBY h8:n plus 1
HINCRBY h8:n zero 1
HGETALL h8:n
SET h8:s str
HSET h8:s f v
HGET h8:s f
HGETALL h8:s
HDEL h8:s f
HINCRBY h8:s f 1
HINCRBY h8:s f x
RPUSH h8:l a
HGET h8:l f
HSET h8:l f v
GET h8:u
LPUSH h8:u x
INCR h8:u
LLEN h8:u
EXPIRE h8:u 100
HSET h8:u extra 1
HINCRBY h8:u count 1
TTL h8:u
EXISTS h8:u
SET h8:u overwritten
GET h8:u
TTL h8:u
hset h8:c Field Value
HGET h8:c field
hget h8:c Field
hGetAll h8:c
HSET
HSET h8:x
HSET h8:x a
HSET h8:x a 1 b
HGET
HGET h8:x
HGET h8:x a b
HGETALL
HGETALL a b
HDEL
HDEL h8:x
HINCRBY
HINCRBY h8:x f
HINCRBY h8:x f 1 2
EXISTS h8:x
DEL h8:u h8:n h8:s h8:l h8:c
DBSIZE
```

- **`HSET h8:u age 31 job dev` 뒤 `HGETALL`:** 있던 필드가 자리를 지키고 새 필드만 뒤에 붙는지. 응답이 1(새로 생긴 것만)인지
- **`HDEL h8:u name` → `HSET h8:u name lee`:** 지우면 당겨지고, 다시 넣으면 맨 뒤인지
- **`HSET h8:d x 1 x 2`:** 같은 필드를 한 번에 두 번 쓰면 1개로 세는지
- **`HSET h8:n word hello plus +5 zero 010`:** `+5`, `010`도 숫자로 안 봅니다(S05 `parse_integer`와 같은 규칙)
- **`HINCRBY h8:s f x`:** 문자열 키여도 인자 에러가 먼저인지
- **넣었다가 깨진 것:** 없습니다

**difftest가 못 잡는 것:** 정수 `:1`과 문자열 `"1"`, nil과 빈 문자열은 redis-cli 출력이 같습니다. 바이트는 `src/command.rs` 단위 테스트 8개가 정답지 값으로 봅니다. 순서가 바뀌는 `swap_remove` 실수도 단위 테스트가 잡습니다.

## 5. 막혔던 곳

- 막힌 곳은 없었습니다. 대신 **순서가 언제 진짜 Redis와 갈라지는지**를 먼저 정답지로 확인했습니다. 값 하나를 65바이트로 넣자 `HSET lh b 1 a <65바이트>`의 `HGETALL`이 a, b 순서로 나왔습니다. 그래서 케이스 파일은 그 아래에서만 봅니다

## 6. 새로 배운 Rust 개념

- 튜플: `(Vec<u8>, Vec<u8>)`처럼 이름 없는 칸 묶음입니다. `.0`, `.1`로 칸을 꺼내고, `for (field, value) in fields.iter()`처럼 풀어서 받습니다
- `Vec::remove`와 `swap_remove`: 둘 다 i번째를 빼지만, `remove`는 뒤를 당겨 순서를 지키고(느림), `swap_remove`는 맨 끝을 그 자리로 옮깁니다(빠름, 순서 깨짐)
- `match`의 빠짐없음: enum에 갈래를 더하면 그 enum을 `match`하는 곳이 전부 컴파일 에러가 납니다. 새 종류를 어떻게 다룰지 빠뜨릴 수 없습니다

## 7. 검증 결과

`kdh/s08-hash` 끝 커밋(`e1cf5e6`)에서 돌린 결과입니다.

```
$ cargo fmt                                  # 통과
$ cargo clippy --all-targets -- -D warnings  # 통과
$ cargo test                                 # 단위 73 passed + tests/blocking.rs 5 passed
$ ./scripts/difftest.sh                      # 통과 515 / 실패 0 (이 중 08-hash.txt 83줄)
```

- 금지 규칙: 프로덕션 코드에 `unwrap()`, `expect(`, `unsafe`, 새 `.clone()` 0개입니다

## 8. 다른 사람 문서를 읽고 (세션 직전에 채움)

- 나와 제일 다른 지점:
- 물어볼 것:
- **남의 케이스로 내 서버를 돌려본 결과:**

## 9. 알려진 차이와 한계

- **필드가 512개를 넘거나, 필드나 값이 64바이트를 넘으면 `HGETALL` 순서가 진짜 Redis와 다릅니다.** 진짜 Redis는 그때 해시 테이블로 바꿔 저장하고, 우리는 계속 넣은 순서입니다
- 필드를 찾을 때 앞에서부터 하나씩 봅니다. 필드가 n개면 `HGET` 한 번이 n칸을 보고, 짝 n개를 넣는 `HSET` 한 번은 n²에 가깝습니다. 그동안 전역 락을 쥐고 있어서 다른 커넥션이 기다립니다
- 필드별 TTL(`HEXPIRE` 등)과 위 1번의 다른 해시 커맨드가 없습니다
