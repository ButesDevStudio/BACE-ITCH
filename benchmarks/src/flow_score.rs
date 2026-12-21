//! Score the submitted-share experiment in examples/screen_flow.py.
//! Each symbol has 90 minutes of [buy count, sell count, buy shares, sell shares].
use serde_json::{json, Value};
use std::cmp::Reverse;

const LOOKBACKS: [usize; 4] = [1, 2, 5, 10];
const FIRST_TARGET: usize = 10;

#[derive(Copy, Clone)]
struct Rule {
    field: usize,
    minutes: usize,
    sign: i8,
}

impl Rule {
    fn label(self) -> Value {
        let metric = if self.field == 2 { "shares" } else { "count" };
        json!([metric, self.minutes, self.sign])
    }

    fn score(self, panel: &[Vec<[u64; 4]>]) -> Result<Score, String> {
        let mut correct = 0;
        let mut n = 0;
        for bins in panel {
            for t in FIRST_TARGET..bins.len() {
                let [_, _, buys, sells] = bins[t];
                if buys == sells {
                    continue;
                }
                // Widen before subtraction. Ten full u64 differences fit in i128.
                // No information from minute t enters the prediction.
                let history: i128 = bins[t - self.minutes..t]
                    .iter()
                    .map(|x| i128::from(x[self.field]) - i128::from(x[self.field + 1]))
                    .sum();
                // Even the reverse rule predicts buy on a neutral history.
                let predict_buy = i128::from(self.sign) * history >= 0;
                correct += usize::from(predict_buy == (buys > sells));
                n += 1;
            }
        }
        if n == 0 {
            return Err("No non-tied outcomes. Check the dates and symbols.".into());
        }
        Ok(Score { correct, n })
    }
}

struct Score {
    correct: usize,
    n: usize,
}

impl Score {
    fn report(&self) -> Value {
        json!({"correct": self.correct, "n": self.n, "accuracy": self.correct as f64 / self.n as f64})
    }
}

pub(crate) fn evaluate(panels: &[Vec<Vec<[u64; 4]>>]) -> Result<Value, String> {
    let [train, validation, later] = panels else {
        return Err("Expected three sessions in chronological order".into());
    };
    for panel in panels {
        if panel.is_empty() || panel.len() != train.len() {
            return Err("Expected the same nonempty symbol list in every session".into());
        }
        for bins in panel {
            if bins.len() != 90 {
                return Err("Expected 90 one-minute bins for every symbol".into());
            }
            if !bins.iter().any(|x| x[0] != 0 || x[1] != 0) {
                return Err("No submissions for a requested symbol in a session".into());
            }
        }
    }

    // The original enumeration order is the tiebreaker for training.
    let mut rules = Vec::with_capacity(16);
    for field in [2, 0] {
        for minutes in LOOKBACKS {
            for sign in [1, -1] {
                rules.push(Rule { field, minutes, sign });
            }
        }
    }
    let scores = rules
        .iter()
        .map(|r| r.score(train))
        .collect::<Result<Vec<_>, _>>()?;
    let mut ranked: Vec<_> = (0..rules.len()).collect();
    ranked.sort_by_key(|&i| Reverse(scores[i].correct));
    let mut checks = vec![Value::Null; rules.len()];
    let mut chosen = ranked[0];
    let mut best = 0;
    for &i in &ranked[..4] {
        let score = rules[i].score(validation)?;
        // Strict improvement retains the training rank for validation ties.
        if score.correct > best {
            best = score.correct;
            chosen = i;
        }
        checks[i] = score.report();
    }
    let result = rules[chosen].score(later)?;
    let simple = rules[0].score(later)?;
    let reports: Vec<_> = rules
        .iter()
        .enumerate()
        .map(|(i, rule)| {
            json!({"rule": rule.label(), "train": scores[i].report(), "validation": checks[i]})
        })
        .collect();
    Ok(json!({
        "question": "Which side submits more shares next minute?",
        "rules": reports,
        "selected": rules[chosen].label(),
        "later": result.report(),
        "repeat_last_minute": simple.report(),
        "test_outcomes_excluding_ties": result.n
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_stops_before_target_and_ties_are_stable() {
        let mut data = vec![vec![vec![[0; 4]; 90]]; 3];
        // The first ten minutes never count as targets. A neutral history
        // should give identical training scores to all 16 rules.
        data[0][0][10] = [1, 0, 5, 0];
        data[1][0][9] = [1, 0, 1, 0];
        data[1][0][10] = [0, 1, 0, 9];
        data[2][0][88] = [0, 1, 0, 1];
        data[2][0][89] = [1, 0, 9, 0];
        let answer = evaluate(&data).unwrap();
        let rules = answer["rules"].as_array().unwrap();
        assert_eq!(rules.len(), 16);
        for (i, rule) in rules.iter().enumerate() {
            assert_eq!(rule["train"]["correct"], 1);
            assert_eq!(rule["validation"].is_null(), i >= 4);
        }
        assert_eq!(answer["selected"], json!(["shares", 1, -1]));
        assert_eq!(answer["later"], json!({"correct": 1, "n": 2, "accuracy": 0.5}));
        assert_eq!(answer["repeat_last_minute"]["correct"], 0);
    }

    #[test]
    fn count_and_shares_are_separate_and_accumulate_without_wrapping() {
        let bins = vec![[2, 1, 2, u64::MAX]; 90];
        let answer = evaluate(&vec![vec![bins; 2]; 3]).unwrap();
        assert_eq!(answer["selected"], json!(["shares", 1, 1]));
        assert_eq!(answer["rules"][6]["train"]["correct"], 160);
        assert_eq!(answer["rules"][8]["train"]["correct"], 0);
        assert_eq!(answer["rules"][9]["train"]["correct"], 160);
    }

    #[test]
    fn rejects_empty_inconsistent_and_unscorable_panels() {
        assert!(evaluate(&[]).is_err());
        let mut data = vec![vec![vec![[1, 0, 1, 0]; 90]]; 3];
        data[2][0].fill([1, 1, 1, 1]);
        assert!(evaluate(&data).is_err());
        data[2][0].fill([0; 4]);
        assert!(evaluate(&data).is_err());
        data[2][0].fill([1, 0, 1, 0]);
        data[2][0].pop();
        assert!(evaluate(&data).is_err());
        data[2].clear();
        assert!(evaluate(&data).is_err());
    }
}
