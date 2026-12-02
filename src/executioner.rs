use std::{
    env,
    io::{Error, Read},
    os::unix::{io::AsRawFd, process::CommandExt},
    process::{Child, Command},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use bincode::serialize_into;

use crate::{
    registry::ListenerInfo,
    utils::{
        clone_fd, close_fd_quiet, unset_cloexec, ENV_PIPE_FDS, ENV_PIPE_READY, ENV_UPGRADE,
        UPGRADE_TRUE_VAL,
    },
};

pub type UpgradeFinished = Result<(), UpgradeError>;

/// How long the parent waits for the child to declare itself ready, unless the application sets
/// its own with [`Ecdysis::set_ready_timeout`](crate::Ecdysis::set_ready_timeout).
pub const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(5);

// The parent checks on the child at least this often while it waits for the ready signal.
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(500);

#[derive(derive_more::From, derive_more::Display)]
#[display("{_variant}")]
pub enum UpgradeError {
    #[display("child exited unexpectedly")]
    ChildExit,

    #[display("timed out waiting for ready signal from child")]
    ChildTimeout,

    #[display("upgrade not started: {}", _0)]
    NotStarted(String),

    #[display("serialization error: {:?}", _0)]
    #[from]
    SerializationError(bincode::Error), //TODO: grr, figure out bincode error
}

pub fn upgrade(fds: Vec<ListenerInfo>, ready_timeout: Duration) -> UpgradeFinished {
    // Equivalent to .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_err()
    if UPGRADING.swap(true, Ordering::Acquire) {
        return Err(UpgradeError::NotStarted(String::from("Already in upgrade")));
    }

    log::debug!("In child, inherited files should be:\n {:?}", fds);
    let pipes = UpgradePipes::new()?;
    let child = exec_upgraded(&pipes.fds, fds.clone())?;
    let (recv_ready, send_listeners) = pipes.take_pipes();

    let send = send_fds(send_listeners, fds);
    let waitc = wait_child(child, ready_timeout, &UPGRADING);
    let waitr = wait_ready(recv_ready);

    // The waitr thread is the arbiter of "moving on". It will
    // end when the child exits (with an error), when threads can't spawn, or
    // when the child successfully declares ready.
    let mut res = match waitr.join() {
        Ok(r) => r,
        _ => Err(UpgradeError::ChildExit),
    };

    UPGRADING.store(false, Ordering::Release);

    // Now we've cancelled timeout, so wait for that:
    waitc.thread().unpark();
    match waitc.join() {
        Ok(Ok(())) => (), // child still running
        Ok(Err(e)) => {
            res = Err(e); // child exited or a timeout happened, this gives us which
                          // even if the child declared ready, overwrite that, because the child
                          // exited if this arm is running.
        }
        Err(_) => panic!("Thread error in upgrade!"),
    }

    // this won't tell us anything new
    let _ = send.join();
    res
}

// This has two uses:
// 1. Prevent double upgrades, as this will not be set back to false until after the upgrade
//    process is complete (on success or failure of the upgrade)
// 2. Cancel the wait_child thread; once the upgrade is finished, wait() is not what we want to do.
pub(crate) static UPGRADING: AtomicBool = AtomicBool::new(false);

impl From<Error> for UpgradeError {
    fn from(e: Error) -> UpgradeError {
        UpgradeError::NotStarted(format!("{:?}", e))
    }
}

// Helper structs for managing all the pipe ends.

// FdPair holds the raw file descriptors - this is a separate struct because we need to
// impl Drop to make sure the fdesc dups are properly closed
struct FdPair {
    recv_listeners_fd: i32,
    send_ready_fd: i32,
}

impl Drop for FdPair {
    fn drop(&mut self) {
        // by the time UpgradePipes that holds this is dropped, the child will have spwaned, and
        // they are no longer neaded. This stops an fd leak.
        close_fd_quiet(self.recv_listeners_fd);
        close_fd_quiet(self.send_ready_fd);
    }
}

// UpgradePipes keeps track of all the pipe ends, allowing us to let the unused ends drop as
// soon as possible, even across the fork/exec. The drops will automatically cleanup the resources
// (see also FdPair, for how this is handled with raw fds).
struct UpgradePipes {
    // for parent
    recv_ready: os_pipe::PipeReader,
    send_listeners: os_pipe::PipeWriter,

    // for child
    fds: FdPair,
}

impl UpgradePipes {
    // The use of separate functions allows us to drop and close the unused os_pipe::Pipe* end as
    // soon as possible, to prevent fd leaks
    fn new() -> Result<UpgradePipes, UpgradeError> {
        let (recv_listeners_fd, send_listeners) = listener_pipes()?;
        let (recv_ready, send_ready_fd) = ready_pipes().inspect_err(|_| {
            close_fd_quiet(recv_listeners_fd);
        })?;

        let fds = FdPair {
            recv_listeners_fd,
            send_ready_fd,
        };

        Ok(Self {
            recv_ready,
            send_listeners,
            fds,
        })
    }

    // make dropping happy
    fn take_pipes(self) -> (os_pipe::PipeReader, os_pipe::PipeWriter) {
        (self.recv_ready, self.send_listeners)
    }
}

// Worker threads
// Send the ListenerInfos to the child.
fn send_fds(
    send_pipe: os_pipe::PipeWriter,
    fds: Vec<ListenerInfo>,
) -> thread::JoinHandle<UpgradeFinished> {
    thread::spawn(move || -> UpgradeFinished {
        serialize_into(send_pipe, &fds).map_err(|e| e.into())
    })
}

// Check that the child is still running for `timeout` after launch. If the child exits or there
// is a timeout, exit the thread. In the case of a timeout, kill the child before exiting. Thread
// exits successfully if neither of those conditions have been met when the spawning thread sets
// `upgrading` to false (and unparks this thread).
fn wait_child(
    mut child: Child,
    timeout: Duration,
    upgrading: &'static AtomicBool,
) -> thread::JoinHandle<UpgradeFinished> {
    thread::spawn(move || {
        let start = Instant::now();
        let poll = poll_interval(timeout);

        while start.elapsed() < timeout {
            // park_timeout rather than sleep, so that the unpark after the child declared ready
            // ends the wait right away. A spurious wakeup only costs an extra check.
            thread::park_timeout(poll.min(timeout.saturating_sub(start.elapsed())));

            proc_wait(&mut child)?;

            if !upgrading.load(Ordering::Acquire) {
                return proc_wait(&mut child);
            }
        }

        let _ = child.kill();
        // wait again to reap
        let _ = child.wait();
        Err(UpgradeError::ChildTimeout)
    })
}

// A tenth of the timeout, so that a short timeout is still checked several times, but no more
// than MAX_POLL_INTERVAL and no less than a millisecond.
fn poll_interval(timeout: Duration) -> Duration {
    (timeout / 10).clamp(Duration::from_millis(1), MAX_POLL_INTERVAL)
}

fn proc_wait(child: &mut Child) -> UpgradeFinished {
    match child.try_wait() {
        Ok(None) => Ok(()),
        _ => Err(UpgradeError::ChildExit),
    }
}

// Wait for the child to declare itself ready.
fn wait_ready(mut recv_ready: os_pipe::PipeReader) -> thread::JoinHandle<UpgradeFinished> {
    thread::spawn(move || -> UpgradeFinished {
        let mut buf = [0; 2];

        if recv_ready.read_exact(&mut buf).is_ok() && &buf == b"OK" {
            return Ok(());
        }
        Err(UpgradeError::ChildExit)
    })
}

// Helpers
// Setup environment and launch the upgraded process
fn exec_upgraded(pipe_fds: &FdPair, inherit_fds: Vec<ListenerInfo>) -> Result<Child, Error> {
    let mut run_args: Vec<String> = env::args().collect();
    let cmdline = run_args.remove(0);
    let cwd = env::current_dir()?;

    let mut cmd = Command::new(cmdline);
    cmd.args(run_args)
        .current_dir(cwd)
        .env(ENV_UPGRADE, UPGRADE_TRUE_VAL)
        .env(ENV_PIPE_FDS, format!("{}", pipe_fds.recv_listeners_fd))
        .env(ENV_PIPE_READY, format!("{}", pipe_fds.send_ready_fd));

    #[cfg(feature = "systemd_sockets")]
    {
        // dont share LISTEN_* variables with the child process
        cmd.env_remove(crate::tokio_ecdysis::systemd_sockets::LISTEN_PID);
        cmd.env_remove(crate::tokio_ecdysis::systemd_sockets::LISTEN_FDNAMES);
        cmd.env_remove(crate::tokio_ecdysis::systemd_sockets::LISTEN_FDS);
    }

    // This will run after fork, and after setting up the child's stdin, stdout and stderr, but
    // before calling exec. We change the fds we will pass to the child to not have CLOEXEC bits
    // set. Since CLOEXEC is a property of the FD, not the underlying socket, and this occurs in a
    // different process, the FDs are not going to leak if the user forks for a different reason
    // than upgrade (e.g. a shell-out).
    unsafe {
        cmd.pre_exec(move || {
            for i in inherit_fds.iter() {
                unset_cloexec(i.fd);
            }
            Ok(())
        });
    }
    cmd.spawn()
}

// Create pipe for sending the ListenerInfos for open listeners to the child
fn listener_pipes() -> Result<(i32, os_pipe::PipeWriter), UpgradeError> {
    let (recv_listeners, send_listeners) = os_pipe::pipe()?;
    let recv_listeners_fd = clone_fd(recv_listeners.as_raw_fd())?;
    unset_cloexec(recv_listeners_fd);
    Ok((recv_listeners_fd, send_listeners))
}

// Create pipe for having the child notify the parent of success
fn ready_pipes() -> Result<(os_pipe::PipeReader, i32), UpgradeError> {
    let (recv_ready, send_ready) = os_pipe::pipe()?;
    let send_ready_fd = clone_fd(send_ready.as_raw_fd())?;
    unset_cloexec(send_ready_fd);
    Ok((recv_ready, send_ready_fd))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spawn_sleeper() -> Child {
        Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep")
    }

    #[test]
    fn poll_interval_is_a_tenth_of_the_timeout_within_bounds() {
        assert_eq!(poll_interval(DEFAULT_READY_TIMEOUT), MAX_POLL_INTERVAL);
        assert_eq!(poll_interval(Duration::from_secs(60)), MAX_POLL_INTERVAL);
        assert_eq!(
            poll_interval(Duration::from_secs(1)),
            Duration::from_millis(100)
        );
        assert_eq!(poll_interval(Duration::ZERO), Duration::from_millis(1));
    }

    #[test]
    fn a_child_that_never_declares_ready_is_killed_at_the_timeout() {
        static UPGRADING: AtomicBool = AtomicBool::new(true);
        let child = spawn_sleeper();
        let pid = child.id();
        let start = Instant::now();

        let res = wait_child(child, Duration::from_millis(300), &UPGRADING)
            .join()
            .expect("wait_child thread");

        assert!(matches!(res, Err(UpgradeError::ChildTimeout)));
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
        // killed and reaped
        assert!(nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_err());
    }

    // The child is still running when wait_child returns Ok; kill and reap it.
    fn kill_and_reap(pid: u32) {
        let pid = nix::unistd::Pid::from_raw(pid as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
        let _ = nix::sys::wait::waitpid(pid, None);
    }

    #[test]
    fn the_timeout_is_not_capped_at_the_default() {
        static UPGRADING: AtomicBool = AtomicBool::new(true);
        let child = spawn_sleeper();
        let pid = child.id();
        let waitc = wait_child(child, DEFAULT_READY_TIMEOUT * 2, &UPGRADING);

        // Past the default deadline the child is still being waited for.
        thread::sleep(DEFAULT_READY_TIMEOUT + Duration::from_secs(1));
        assert!(!waitc.is_finished());

        UPGRADING.store(false, Ordering::Release);
        waitc.thread().unpark();
        let res = waitc.join().expect("wait_child thread");

        assert!(res.is_ok());
        kill_and_reap(pid);
    }

    #[test]
    fn the_wait_ends_promptly_once_the_upgrade_finishes() {
        static UPGRADING: AtomicBool = AtomicBool::new(true);
        let child = spawn_sleeper();
        let pid = child.id();
        let waitc = wait_child(child, Duration::from_secs(60), &UPGRADING);
        thread::sleep(Duration::from_millis(50));

        let start = Instant::now();
        UPGRADING.store(false, Ordering::Release);
        waitc.thread().unpark();
        let res = waitc.join().expect("wait_child thread");

        assert!(res.is_ok());
        let elapsed = start.elapsed();
        assert!(elapsed < MAX_POLL_INTERVAL, "{elapsed:?}");
        kill_and_reap(pid);
    }

    #[test]
    fn a_child_that_exits_is_reported() {
        static UPGRADING: AtomicBool = AtomicBool::new(true);
        let child = Command::new("true").spawn().expect("spawn true");

        let res = wait_child(child, Duration::from_secs(60), &UPGRADING)
            .join()
            .expect("wait_child thread");

        assert!(matches!(res, Err(UpgradeError::ChildExit)));
    }
}
