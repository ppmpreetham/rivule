use std::env::args;
use std::fs::read_to_string;
use std::io::{self, stderr};
use std::process::ExitCode;

use miette::{IntoDiagnostic, Result, WrapErr, miette};
use pg_walstream::CancellationToken;
use rivule_config::Properties;
use rivule_engine::{Chain, Engine, Exporter, Meters, Problems, check_naming, check_notifications};
use rivule_postgres::{CONTEXT, Config, Error, NAME, run};
use rustls::crypto::aws_lc_rs;
use tracing_subscriber::EnvFilter;

const INTERRUPT: u8 = 130;
const TERMINATE: u8 = 143;
#[cfg(unix)]
const HANGUP: u8 = 129;

#[cfg(unix)]
struct Interrupts([tokio::signal::unix::Signal; 3]);

#[cfg(unix)]
impl Interrupts {
    fn listen() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self([
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
            signal(SignalKind::hangup())?,
        ]))
    }

    async fn next(&mut self) -> u8 {
        let Self([interrupt, terminate, hangup]) = self;
        tokio::select! {
            _ = interrupt.recv() => INTERRUPT,
            _ = terminate.recv() => TERMINATE,
            _ = hangup.recv() => HANGUP,
        }
    }
}

#[cfg(windows)]
struct Interrupts {
    interrupt: tokio::signal::windows::CtrlC,
    close: tokio::signal::windows::CtrlClose,
    logoff: tokio::signal::windows::CtrlLogoff,
    shutdown: tokio::signal::windows::CtrlShutdown,
}

#[cfg(windows)]
impl Interrupts {
    fn listen() -> io::Result<Self> {
        use tokio::signal::windows::{ctrl_c, ctrl_close, ctrl_logoff, ctrl_shutdown};
        Ok(Self {
            interrupt: ctrl_c()?,
            close: ctrl_close()?,
            logoff: ctrl_logoff()?,
            shutdown: ctrl_shutdown()?,
        })
    }

    async fn next(&mut self) -> u8 {
        let Self { interrupt, close, logoff, shutdown } = self;
        tokio::select! {
            _ = interrupt.recv() => INTERRUPT,
            _ = close.recv() => TERMINATE,
            _ = logoff.recv() => TERMINATE,
            _ = shutdown.recv() => TERMINATE,
        }
    }
}

#[cfg(unix)]
fn dumps() -> io::Result<tokio::signal::unix::Signal> {
    use tokio::signal::unix::{SignalKind, signal};
    signal(SignalKind::quit())
}

#[cfg(windows)]
fn dumps() -> io::Result<tokio::signal::windows::CtrlBreak> {
    tokio::signal::windows::ctrl_break()
}

#[tokio::main(worker_threads = 1)]
async fn main() -> Result<ExitCode> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(stderr)
        .init();
    aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| miette!("TLS is already set up"))?;
    let path = args().nth(1).ok_or_else(|| miette!("usage: rivule <application.properties>"))?;
    let text = read_to_string(&path).into_diagnostic().wrap_err(path)?;
    let mut properties = Properties::parse(&text).into_diagnostic()?;
    let mut problems = Problems::default();
    let config = Config::read(&mut properties, &mut problems).into_diagnostic()?;
    let meters = Meters::open(&properties, CONTEXT, &mut problems).into_diagnostic()?;
    check_notifications(&properties, &mut problems).await.into_diagnostic()?;
    check_naming(&properties, &mut problems).into_diagnostic()?;
    let exporter = Exporter::bind().await.into_diagnostic()?;
    let stop = CancellationToken::new();
    let signal = stop.child_token();
    let mut interrupts = Interrupts::listen().into_diagnostic()?;
    let mut dumps = dumps().into_diagnostic()?;
    tokio::spawn(async move {
        while dumps.recv().await.is_some() {
            tracing::warn!("a thread dump was requested; Rivule has no JVM threads to print");
        }
    });
    let interrupted = tokio::spawn(async move {
        let code = interrupts.next().await;
        stop.cancel();
        tokio::spawn(async move {
            loop {
                interrupts.next().await;
            }
        });
        code
    });
    let work = Box::pin(capture(&properties, &config, problems, meters, &signal));
    let finished = match exporter {
        Some(exporter) => tokio::select! {
            finished = work => finished,
            never = exporter.serve(meters) => match never {},
        },
        None => work.await,
    };
    if !signal.is_cancelled() {
        return finished.map(|()| ExitCode::SUCCESS);
    }
    if let Err(error) = finished {
        let cause: &dyn std::error::Error = &*error;
        tracing::error!("Debezium engine completed with a failure: {}", Chain(cause));
    }
    Ok(ExitCode::from(interrupted.await.into_diagnostic()?))
}

async fn capture(
    properties: &Properties,
    config: &Config,
    problems: Problems,
    meters: &'static Meters,
    signal: &CancellationToken,
) -> Result<()> {
    let started = async {
        match config.verify(problems).await {
            Ok(()) => Engine::open(properties, NAME, meters).await.map(Ok).into_diagnostic(),
            Err(error) => Ok(Err(error)),
        }
    };
    let engine = tokio::select! {
        engine = started => engine?,
        () = signal.cancelled() => return Ok(()),
    };
    let finished = match engine {
        Ok(engine) => Box::pin(run(config, engine, signal)).await,
        Err(error) => Err::<(), Error>(error),
    };
    if !config.shutdown_on_completion && !signal.is_cancelled() {
        match &finished {
            Ok(()) => tracing::info!("Debezium engine completed normally"),
            Err(error) => {
                tracing::error!(error = %Chain(error), "Debezium engine completed with a failure");
            }
        }
        tracing::warn!(
            "'debezium.shutdown.on.completion' is disabled; the process stays alive after the engine stopped"
        );
        signal.cancelled().await;
        return Ok(());
    }
    finished.into_diagnostic()
}
