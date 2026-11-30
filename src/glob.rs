//! `KEYS`와 `SCAN MATCH`가 쓰는 글롭 패턴 매칭입니다.
//!
//! 진짜 Redis의 `stringmatchlen`(util.c)을 그대로 옮겼습니다. 문법이 깨진 패턴(닫히지 않은 `[` 등)에서도
//! 진짜 Redis와 같은 답을 내야 해서, 깔끔하게 다시 짜지 않고 같은 순서로 같은 경우를 봅니다.
//!
//! - `*`  아무 글자나 0개 이상
//! - `?`  아무 글자나 딱 1개
//! - `[abc]` 그중 1개, `[^abc]` 그것 말고 1개, `[a-z]` 범위 안의 1개 (`[z-a]`처럼 뒤집혀도 됩니다)
//! - `\x` 글자 `x` 그대로 (`\*`는 별표 글자)

/// 진짜 Redis처럼 `*`가 1000단계를 넘게 겹치면 맞지 않는 것으로 봅니다. `*a*a*a…` 같은 패턴으로 스택을 다 쓰는 걸 막습니다.
const MAX_NESTING: usize = 1000;

pub fn matches(pattern: &[u8], string: &[u8]) -> bool {
    let mut give_up = false;
    match_here(pattern, string, &mut give_up, 0)
}

/// `p`는 패턴에서, `s`는 문자열에서 지금 보는 자리입니다.
/// `give_up`은 "뒤쪽이 문자열 어디서 시작해도 안 맞는다"가 밝혀졌다는 표시입니다. 그러면 앞의 `*`가 더 길게 먹어 봐도 소용없어서 바로 끝냅니다.
fn match_here(pattern: &[u8], string: &[u8], give_up: &mut bool, nesting: usize) -> bool {
    if nesting > MAX_NESTING {
        return false;
    }
    let (mut p, mut s) = (0, 0);
    while p < pattern.len() && s < string.len() {
        match pattern[p] {
            b'*' => {
                // 붙어 있는 별표는 하나와 같습니다.
                while p + 1 < pattern.len() && pattern[p + 1] == b'*' {
                    p += 1;
                }
                // 별표가 패턴의 끝이면 남은 문자열이 무엇이든 맞습니다.
                if p + 1 == pattern.len() {
                    return true;
                }
                // 별표가 0글자, 1글자, 2글자… 먹은 경우를 차례로 해 봅니다.
                while s < string.len() {
                    if match_here(&pattern[p + 1..], &string[s..], give_up, nesting + 1) {
                        return true;
                    }
                    if *give_up {
                        return false;
                    }
                    s += 1;
                }
                *give_up = true;
                return false;
            }
            b'?' => s += 1,
            b'[' => {
                p += 1;
                let negate = pattern.get(p) == Some(&b'^');
                if negate {
                    p += 1;
                }
                let mut matched = false;
                loop {
                    let rest = pattern.len() - p;
                    if rest >= 2 && pattern[p] == b'\\' {
                        // `[\]]`처럼 대괄호 안에서도 `\` 다음 글자는 그대로입니다.
                        p += 1;
                        if pattern[p] == string[s] {
                            matched = true;
                        }
                    } else if rest >= 1 && pattern[p] == b']' {
                        break;
                    } else if rest == 0 {
                        // `]` 없이 패턴이 끝났습니다. 진짜 Redis는 한 칸 물러나서 끝냅니다.
                        // 그래서 `ab[c`는 `[c]`처럼 동작합니다.
                        p -= 1;
                        break;
                    } else if rest >= 3 && pattern[p + 1] == b'-' {
                        let (low, high) = if pattern[p] <= pattern[p + 2] {
                            (pattern[p], pattern[p + 2])
                        } else {
                            (pattern[p + 2], pattern[p])
                        };
                        if (low..=high).contains(&string[s]) {
                            matched = true;
                        }
                        p += 2;
                    } else if pattern[p] == string[s] {
                        matched = true;
                    }
                    p += 1;
                }
                if negate {
                    matched = !matched;
                }
                if !matched {
                    return false;
                }
                s += 1;
            }
            b'\\' => {
                // 패턴 맨 끝의 `\`는 글자 `\` 자신입니다.
                if pattern.len() - p >= 2 {
                    p += 1;
                }
                if pattern[p] != string[s] {
                    return false;
                }
                s += 1;
            }
            byte => {
                if byte != string[s] {
                    return false;
                }
                s += 1;
            }
        }
        p += 1;
        // 문자열을 다 썼으면, 패턴에 남은 별표는 0글자를 먹은 것으로 칩니다.
        if s == string.len() {
            while p < pattern.len() && pattern[p] == b'*' {
                p += 1;
            }
            break;
        }
    }
    p == pattern.len() && s == string.len()
}

#[cfg(test)]
mod tests {
    use super::matches;

    /// 기대값은 진짜 Redis 8.10.2에 `SET s10:abc v` 뒤 `KEYS <패턴>`을 보내서 나온 결과입니다.
    #[test]
    fn 진짜_redis와_같은_답을_낸다() {
        let key = b"s10:abc";
        let yes: &[&str] = &[
            "*",
            "s10:*",
            "s10:a?c",
            "s10:a[bx]c",
            "s10:a[^x]c",
            "s10:a[a-c]c",
            "s10:a[c-a]c",
            "s10:a\\bc",
            "s10:abc*",
            "s10:*abc*",
            "s10:**",
            "s10:a*c",
            "s10:?bc",
            "s10:ab[c",
            "s10:ab[c]",
            "s10:ab[^]",
            "s10:ab[\\c]",
            "s10:ab[c-",
        ];
        let no: &[&str] = &[
            "s10:a[^b]c",
            "s10:a[\\]]c",
            "s10:a[b",
            "s10:a[",
            "s10:[",
            "s10:abc\\",
            "s10:a*b",
            "s10:????",
            "s10:ab[]c]",
            "s10:ab[]",
            "s10:ab[-]",
            "s10:ab[a-]",
            "s10:ab[b-]",
            "s10:ab[^c",
            "S10:*",
            "",
        ];
        for pattern in yes {
            assert!(
                matches(pattern.as_bytes(), key),
                "{pattern} 는 맞아야 합니다"
            );
        }
        for pattern in no {
            assert!(
                !matches(pattern.as_bytes(), key),
                "{pattern} 는 안 맞아야 합니다"
            );
        }
    }

    #[test]
    fn 대괄호_안의_특수한_글자() {
        // `]`가 맨 앞에 오면 빈 묶음으로 끝납니다. `-`는 범위의 양끝이 아니면 글자 그대로입니다.
        assert!(!matches(b"s10:a[]]c", b"s10:a]c"));
        assert!(matches(b"s10:a]c", b"s10:a]c"));
        assert!(!matches(b"s10:a[^]]c", b"s10:a]c"));
        assert!(matches(b"s10:a[-]c", b"s10:a-c"));
        assert!(!matches(b"s10:a[a-]c", b"s10:a-c"));
        assert!(matches(b"s10:a[-a]c", b"s10:a-c"));
        assert!(matches(b"s10:a[,-.]c", b"s10:a-c"));
        // 문자열을 다 써도 남은 별표는 0글자를 먹습니다.
        assert!(matches(b"s10:*", b"s10:"));
        assert!(!matches(b"s10:?", b"s10:"));
        // `\[`는 대괄호 글자 그대로입니다.
        assert!(matches(b"s10:ab\\[c", b"s10:ab[c"));
        assert!(!matches(b"s10:ab[c", b"s10:ab[c"));
    }

    #[test]
    fn 별표가_아주_많아도_스택이_넘치지_않는다() {
        let pattern = "*a".repeat(5000);
        let string = "a".repeat(100);
        assert!(!matches(pattern.as_bytes(), string.as_bytes()));
        assert!(matches("*".repeat(100_000).as_bytes(), b"anything"));
    }
}
