use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

type StateId = usize;

/// Represents a state in the machine.
///
/// NB: State ID corresponds to its position on the list.
struct State {
    next: StateId,
    kind: StateKind,
}

enum StateKind {
    Print(String),
    Wait(Duration),
    Fork(Vec<StateId>),
    EndFork,
    End,
}

#[derive(Clone)]
struct Machine {
    states: Arc<[State]>,
}

impl Machine {
    pub fn new(states: impl Into<Arc<[State]>>) -> Self {
        let states = states.into();
        assert!(!states.is_empty());
        Machine { states }
    }

    pub async fn run(&self) {
        self.clone().run_state(0, false).await
    }

    fn run_state(
        self,
        mut id: StateId,
        in_branch: bool,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            loop {
                let state = &self.states[id];
                match &state.kind {
                    StateKind::Print(message) => println!("{message}"),
                    StateKind::Wait(duration) => {
                        smol::Timer::after(*duration).await;
                    }
                    StateKind::Fork(branches) => {
                        join_all(branches.iter().map(|b| {
                            let m = self.clone();
                            m.run_state(*b, true)
                        }))
                        .await;
                    }
                    StateKind::EndFork if in_branch => return,
                    StateKind::End if !in_branch => return,
                    StateKind::EndFork | StateKind::End => panic!("invalid end state"),
                }
                id = state.next;
            }
        })
    }
}

fn main() {
    use StateKind::*;

    let s = |next, kind| State { next, kind };
    let ms = Duration::from_millis;

    let states = vec![
        // main line
        s(1, Print("start".into())),       // 0
        s(2, Wait(ms(1000))),              // 1
        s(3, Print("will branch".into())), // 2
        s(14, Fork(vec![4, 10])),          // 3  -> resumes at 14 after join
        // branch b (~2s)
        s(5, Print("branch b start".into())), // 4
        s(6, Wait(ms(1000))),                 // 5
        s(7, Print("branch b mid".into())),   // 6
        s(8, Wait(ms(1000))),                 // 7
        s(9, Print("branch b end".into())),   // 8
        s(9, EndFork),                        // 9
        // branch c (~1.5s)
        s(11, Print("branch c start".into())), // 10
        s(12, Wait(ms(1500))),                 // 11
        s(13, Print("branch c end".into())),   // 12
        s(13, EndFork),                        // 13
        // after the join
        s(15, Print("branches joined".into())), // 14
        s(15, End),                             // 15
    ];

    let machine = Machine::new(states);
    smol::block_on(machine.run());
}

async fn join_all<T, Fut>(futures: impl IntoIterator<Item = Fut>) -> Vec<T>
where
    T: Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
{
    let tasks: Vec<_> = futures.into_iter().map(smol::spawn).collect();
    let mut results = Vec::with_capacity(tasks.len());
    for task in tasks {
        results.push(task.await);
    }
    results
}
