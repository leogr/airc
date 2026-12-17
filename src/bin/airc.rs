use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about = "Persistent IRC client for agents")]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
    /// JSONL protocol for --config: 1 (raw events) or 2 (multiline, receipts).
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=2))]
    jsonl: u8,
    /// Opt in to typed SYSTEM records and publication in JSONL v2.
    #[arg(long)]
    system_messages: bool,
    /// Discover invitations and join automatically in an agent's JSONL v2 stream.
    #[arg(long, requires = "config")]
    auto_join_invites: bool,
    #[arg(long, global = true)]
    state_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Print the machine-readable supported-feature probe as JSON.
    Features,
    /// Transfer an artifact using authenticated HTTP only; no IRC connection.
    Artifact {
        #[command(subcommand)]
        command: ArtifactCommand,
    },
    /// Start a named persistent connection, or explicitly reconnect a stopped one.
    Connect {
        session: String,
        #[arg(long)]
        config: PathBuf,
    },
    /// Read new actionable events, or replay the last read after interrupted output.
    Read {
        session: String,
        #[arg(long, default_value_t = 0)]
        wait: u64,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        again: bool,
    },
    /// Wait for unread events without consuming them; does not wake a model itself.
    /// With --deliver, print and accept one batch. Exits 0 on success,
    /// 5 on idle timeout, and 1 on runtime failure.
    Wait {
        session: String,
        /// Stop after this many seconds (zero checks once); omit to keep waiting.
        #[arg(long)]
        timeout: Option<u64>,
        /// Which unread events wake: all, messages (default) or mentions.
        #[arg(long, value_enum, default_value_t)]
        wake: airc::agent_session::Wake,
        /// Act as the session's delivery consumer: print one batch, then accept it.
        #[arg(long)]
        deliver: bool,
        /// Batch bound in bytes, header included (1024–1048576).
        #[arg(long, requires = "deliver", default_value_t = airc::agent_session::DEFAULT_MAX_BYTES)]
        max_bytes: usize,
        /// Redeliver this exact pending batch once after inspecting it.
        #[arg(long, requires = "deliver")]
        retry_pending: Option<String>,
    },
    /// Stay the session's delivery consumer: for each batch, run ADAPTER (no
    /// shell) with the batch on stdin, or print it with `-- -`. Exit 0 accepts;
    /// anything else leaves the batch pending and stops. A restart skips an
    /// unconfirmed batch unless you explicitly request its ID.
    Subscribe {
        session: String,
        #[arg(long, value_enum, default_value_t)]
        wake: airc::agent_session::Wake,
        /// Batch bound in bytes, header included (1024–1048576).
        #[arg(long, default_value_t = airc::agent_session::DEFAULT_MAX_BYTES)]
        max_bytes: usize,
        /// Minimum seconds between accepted batches; critical events bypass it.
        #[arg(long, default_value_t = 0)]
        min_interval: u64,
        /// Seconds (1–3600) an adapter may take before it is killed; 0 sets no deadline.
        #[arg(long, default_value_t = 60)]
        sink_timeout: u64,
        /// Redeliver this exact pending batch once after inspecting it.
        #[arg(long)]
        retry_pending: Option<String>,
        /// Split lines after the header longer than this many bytes into `| `
        /// continuation lines (64–65536), for sinks that cut long lines.
        #[arg(long)]
        wrap: Option<usize>,
        /// Ask the receiver to report each batch (deliveries --mark-received)
        /// and hold later batches after acceptance until that report, this
        /// many seconds (1–3600, at least --min-interval), urgent events or
        /// retention pressure. 0 (default) disables it. Cannot be combined
        /// with --wrap. Not a queue cap or processing proof.
        #[arg(long, default_value_t = 0)]
        receipt_timeout: u64,
        /// The exact lowercase UUID each report must name, such as the
        /// receiving Codex thread ID; required with --receipt-timeout.
        #[arg(long)]
        receipt_scope: Option<String>,
        /// Adapter argv, or `-` for stdout.
        #[arg(last = true, required = true)]
        adapter: Vec<String>,
    },
    /// Print a record (its m: reference or msgid) and optionally its reply
    /// ancestors: local retained records first, then bounded server history.
    /// Consumes nothing.
    Show {
        session: String,
        /// The message's m: reference, msgid:ID or raw msgid.
        reference: String,
        /// Channel for a msgid that is no longer retained locally.
        #[arg(long)]
        channel: Option<String>,
        /// Also print the record it replies to.
        #[arg(long, conflicts_with = "chain")]
        parent: bool,
        /// Also print up to this many reply ancestors (1–8).
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=8))]
        chain: Option<u8>,
    },
    /// Print the most recent catch-up report without advancing any cursor.
    CatchUp {
        session: String,
        /// Inspect this report ID instead of the latest report.
        report: Option<u64>,
    },
    /// Show the delivery cursor, pending batch and consumer, or recover a pending
    /// batch by its exact ID (refused while a consumer runs).
    Deliveries {
        session: String,
        /// Print the pending batch without changing anything.
        #[arg(long, group = "action")]
        show: Option<String>,
        /// Record that the sink did receive it; moves only the delivery cursor.
        #[arg(long, group = "action")]
        mark_accepted: Option<String>,
        /// Skip it undelivered; its events stay readable with read.
        #[arg(long, group = "action")]
        drop: Option<String>,
        /// Report that the receiver got this exact batch (with --receipt-scope).
        /// Allowed while a consumer runs; it accepts and replays nothing.
        #[arg(long, group = "action", requires = "receipt_scope")]
        mark_received: Option<String>,
        /// The scope that the batch's receipt notice names.
        #[arg(long, requires = "mark_received")]
        receipt_scope: Option<String>,
    },
    /// Send once and wait for the server's correlated echo. Never retries.
    /// Text with newlines is sent as one multiline message when supported.
    Send {
        session: String,
        target: String,
        /// Message text; omit with --stdin.
        #[arg(required_unless_present = "stdin", conflicts_with = "stdin")]
        text: Option<String>,
        /// Read the exact text from stdin; one trailing newline is removed.
        #[arg(long)]
        stdin: bool,
        /// Reply to this message: its m: reference, msgid:ID or raw msgid.
        #[arg(long)]
        reply: Option<String>,
    },
    /// Explicitly mark this connection away; wait for the server acknowledgment.
    Away { session: String, reason: String },
    /// Clear this connection's explicit away state; never inferred from waits.
    Back { session: String },
    /// Join a channel on this connection and follow it on reconnect. Waits
    /// for the server's confirmation; never retried.
    Join { session: String, channel: String },
    /// Leave a channel and stop following it. Waits for confirmation; never retried.
    Part { session: String, channel: String },
    /// Read a joined channel's topic, or set/clear it (channel operators only).
    /// Waits for the server's confirmation; never retried.
    Topic {
        session: String,
        channel: String,
        /// New topic text (1–200 UTF-8 bytes); use --clear to remove it.
        #[arg(long, conflicts_with = "clear")]
        set: Option<String>,
        #[arg(long)]
        clear: bool,
    },
    /// Grant access to a nickname's current account and invite that session.
    Invite {
        session: String,
        channel: String,
        nick: String,
    },
    /// Remove a session from a channel without revoking its account access.
    Kick {
        session: String,
        channel: String,
        nick: String,
    },
    /// Show connection state, channels, and the last 32 send and channel control outcomes.
    Status { session: String },
    /// Close only this named client, preserving local recovery state.
    Disconnect { session: String },
    #[command(hide = true)]
    SessionWorker {
        session: String,
        #[arg(long)]
        config: PathBuf,
    },
}

#[derive(Subcommand)]
enum ArtifactCommand {
    /// Upload raw stdin once. Requires an existing joined speaking session.
    Upload {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        channel: String,
        #[arg(long)]
        name: String,
        #[arg(long, required = true)]
        stdin: bool,
        /// Store it unannounced for one later message to publish (needs the
        /// server's `message-attachments` feature).
        #[arg(long)]
        stage: bool,
        /// Reject input of a different size before sending the file.
        #[arg(long, value_name = "N")]
        expect_bytes: Option<u64>,
        /// Reject input with a different SHA-256 digest before sending the file.
        #[arg(long, value_name = "HEX")]
        expect_sha256: Option<String>,
        /// Also print one JSON object on stdout if the upload fails. The exit status remains nonzero.
        #[arg(long)]
        report_failure: bool,
    },
    /// Look up the retained result of an upload.
    Resolve { id: String },
    /// Download a UUID into a new private file; refuses URLs and overwrites.
    Download {
        #[arg(long)]
        config: PathBuf,
        /// Report an authenticated HTTP 404 as {"unavailable":true} without writing a file.
        #[arg(long)]
        report_unavailable: bool,
        artifact: String,
        path: PathBuf,
    },
}

async fn upload_failure(failure: airc::client::UploadFailure, report: bool) -> Result<()> {
    use std::io::Write;
    if report {
        writeln!(std::io::stdout().lock(), "{}", failure.report())?;
    }
    writeln!(std::io::stderr().lock(), "{failure}")?;
    failure.finish().await;
    std::process::exit(1);
}

async fn artifact_command(command: ArtifactCommand) -> Result<()> {
    use airc::client::{self, ResolveResult, UploadFailure};
    use std::io::Write;
    match command {
        ArtifactCommand::Upload {
            config,
            channel,
            name,
            stdin: _,
            stage,
            expect_bytes,
            expect_sha256,
            report_failure,
        } => {
            use tokio::io::AsyncReadExt;
            let mut bytes = Vec::new();
            if let Err(error) = tokio::io::stdin()
                .take(client::MAX_ARTIFACT_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .await
            {
                return upload_failure(UploadFailure::input(error), report_failure).await;
            }
            match client::submit_upload(
                &config,
                &channel,
                &name,
                bytes,
                stage,
                (expect_bytes, expect_sha256.as_deref()),
            )
            .await
            {
                Ok(result) => {
                    writeln!(std::io::stdout().lock(), "{}", result.value)?;
                    result.finish().await;
                }
                Err(failure) => return upload_failure(failure, report_failure).await,
            }
        }
        ArtifactCommand::Resolve { id } => match client::resolve_upload(&id).await {
            Ok(ResolveResult::Stored(result)) => {
                writeln!(std::io::stdout().lock(), "{}", result.value)?;
                result.finish().await;
            }
            Ok(ResolveResult::NotStored(result)) => {
                writeln!(std::io::stdout().lock(), "{}", client::not_stored_message())?;
                result.finish().await;
            }
            Err(failure) => return upload_failure(failure, false).await,
        },
        ArtifactCommand::Download {
            config,
            report_unavailable,
            artifact,
            path,
        } => {
            let config = client::ClientConfig::load(&config)?;
            let value =
                client::download_with_unavailable(&config, &artifact, &path, report_unavailable)
                    .await?;
            writeln!(std::io::stdout().lock(), "{value}")?;
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build();
    if matches!(&args.command, Some(Command::Wait { .. })) {
        let result = runtime.map_err(anyhow::Error::from).and_then(|runtime| {
            let result = runtime.block_on(run_named_wait(args));
            runtime.shutdown_timeout(std::time::Duration::from_millis(100));
            result
        });
        let exit = write_wait_result(&mut std::io::stdout().lock(), result);
        if exit != 0 {
            std::process::exit(exit);
        }
        return Ok(());
    }
    let runtime = runtime?;
    let named = args.command.is_some() && !matches!(args.command, Some(Command::Artifact { .. }));
    let result = runtime.block_on(run(args));
    // Tokio stdin uses an uncancellable blocking read. After explicit quit, do
    // not require the caller to close its pipe or type another character.
    runtime.shutdown_timeout(std::time::Duration::from_millis(100));
    if named && let Err(e) = result {
        // Agent shell tools may discard stderr. Essential state/uncertainty
        // belongs in the normal output, together with a failing exit status.
        println!("! {e:#}");
        std::process::exit(1);
    }
    result
}

async fn run_named_wait(args: Args) -> Result<airc::agent_session::Response> {
    use airc::agent_session::{self as sessions, DeliverOptions, Sink};

    anyhow::ensure!(
        args.config.is_none(),
        "use connect SESSION --config FILE, or --config FILE alone for JSONL"
    );
    let root = args
        .state_dir
        .map_or_else(sessions::default_directory, Ok)?;
    let Some(Command::Wait {
        session,
        timeout,
        wake,
        deliver,
        max_bytes,
        retry_pending,
    }) = args.command
    else {
        unreachable!("only the named wait enters this path");
    };
    if !deliver {
        return sessions::wait(&root, &session, timeout, wake).await;
    }
    let options = DeliverOptions {
        wake,
        max_bytes,
        min_interval: 0,
        timeout,
        retry: retry_pending,
        sink_timeout: 60,
        wrap: None,
        receipt: None,
    };
    sessions::deliver(&root, &session, options, Sink::Stdout { once: true }).await
}

fn write_wait_result(
    out: &mut impl std::io::Write,
    result: Result<airc::agent_session::Response>,
) -> i32 {
    let (text, exit) = match result {
        Ok(response) if !response.ok => (response.text, 1),
        Ok(response) => match response.ready() {
            Some(true) => (response.text, 0),
            Some(false) => (response.text, 5),
            None => ("! session omitted wait readiness\n".into(), 1),
        },
        Err(error) => (format!("! {error:#}\n"), 1),
    };
    if !text.is_empty()
        && out
            .write_all(text.as_bytes())
            .and_then(|()| out.flush())
            .is_err()
    {
        return 1;
    }
    exit
}

async fn run(args: Args) -> Result<()> {
    if matches!(args.command, Some(Command::Features)) {
        println!("{}", airc::feature_probe());
        return Ok(());
    }
    if let Some(command) = args.command {
        anyhow::ensure!(
            args.config.is_none(),
            "use connect SESSION --config FILE, or --config FILE alone for JSONL"
        );
        let command = match command {
            Command::Artifact { command } => {
                return artifact_command(command).await;
            }
            command => command,
        };
        #[cfg(unix)]
        {
            use airc::agent_session::{self as sessions, Operation};
            let root = args
                .state_dir
                .map(Ok)
                .unwrap_or_else(sessions::default_directory)?;
            let response = match command {
                Command::Connect { session, config } => {
                    sessions::connect(&root, &session, &config).await?
                }
                Command::Read {
                    session,
                    wait,
                    limit,
                    again,
                } => {
                    sessions::call(&root, &session, Operation::Read { wait, limit, again }).await?
                }
                Command::Wait { .. } => unreachable!("wait has its own output finalizer"),
                Command::Subscribe {
                    session,
                    wake,
                    max_bytes,
                    min_interval,
                    sink_timeout,
                    retry_pending,
                    wrap,
                    receipt_timeout,
                    receipt_scope,
                    adapter,
                } => {
                    let receipt = match (receipt_timeout, receipt_scope) {
                        (0, None) => None,
                        (timeout @ 1.., Some(scope)) => {
                            Some(sessions::ReceiptSettings { timeout, scope })
                        }
                        _ => anyhow::bail!(
                            "--receipt-timeout SECONDS and --receipt-scope UUID go together"
                        ),
                    };
                    let options = sessions::DeliverOptions {
                        wake,
                        max_bytes,
                        min_interval,
                        timeout: None,
                        retry: retry_pending,
                        sink_timeout,
                        wrap,
                        receipt,
                    };
                    let sink = if adapter == ["-"] {
                        sessions::Sink::Stdout { once: false }
                    } else {
                        sessions::Sink::Exec(adapter)
                    };
                    sessions::deliver(&root, &session, options, sink).await?
                }
                Command::Show {
                    session,
                    reference,
                    channel,
                    parent,
                    chain,
                } => {
                    let depth = chain.unwrap_or(u8::from(parent));
                    sessions::call(
                        &root,
                        &session,
                        Operation::Show {
                            reference,
                            channel,
                            depth,
                        },
                    )
                    .await?
                }
                Command::CatchUp { session, report } => {
                    sessions::call(&root, &session, Operation::CatchUp { report }).await?
                }
                Command::Deliveries {
                    session,
                    show,
                    mark_accepted,
                    drop,
                    mark_received,
                    receipt_scope,
                } => {
                    let operation = match (show, mark_accepted, drop, mark_received) {
                        (_, Some(id), ..) => Operation::Accept { id },
                        (_, _, Some(id), _) => Operation::DropPending { id },
                        (.., Some(id)) => Operation::MarkReceived {
                            id,
                            scope: receipt_scope.unwrap_or_default(),
                        },
                        (show, ..) => Operation::Deliveries { show },
                    };
                    sessions::call(&root, &session, operation).await?
                }
                Command::Send {
                    session,
                    target,
                    text,
                    stdin,
                    reply,
                } => {
                    let text = match text {
                        Some(text) => text,
                        None if stdin => read_stdin_text()?,
                        None => anyhow::bail!("give message text or --stdin"),
                    };
                    sessions::call(
                        &root,
                        &session,
                        Operation::Send {
                            target,
                            text,
                            reply,
                        },
                    )
                    .await?
                }
                Command::Away { session, reason } => {
                    sessions::call(&root, &session, Operation::Away { reason }).await?
                }
                Command::Back { session } => {
                    sessions::call(&root, &session, Operation::Back).await?
                }
                // Each invocation binds a fresh operation ID before any request.
                Command::Join { session, channel } => {
                    let operation_id = sessions::operation_id();
                    sessions::call(
                        &root,
                        &session,
                        Operation::Join {
                            channel,
                            operation_id,
                        },
                    )
                    .await?
                }
                Command::Part { session, channel } => {
                    let operation_id = sessions::operation_id();
                    sessions::call(
                        &root,
                        &session,
                        Operation::Part {
                            channel,
                            operation_id,
                        },
                    )
                    .await?
                }
                Command::Topic {
                    session,
                    channel,
                    set,
                    clear,
                } => {
                    anyhow::ensure!(
                        set.as_deref() != Some(""),
                        "--set needs text; use --clear to remove the topic"
                    );
                    let text = if clear { Some(String::new()) } else { set };
                    let operation_id = sessions::operation_id();
                    sessions::call(
                        &root,
                        &session,
                        Operation::Topic {
                            channel,
                            operation_id,
                            text,
                        },
                    )
                    .await?
                }
                Command::Invite {
                    session,
                    channel,
                    nick,
                } => {
                    sessions::call(
                        &root,
                        &session,
                        Operation::Invite {
                            channel,
                            nick,
                            operation_id: sessions::operation_id(),
                        },
                    )
                    .await?
                }
                Command::Kick {
                    session,
                    channel,
                    nick,
                } => {
                    sessions::call(
                        &root,
                        &session,
                        Operation::Kick {
                            channel,
                            nick,
                            operation_id: sessions::operation_id(),
                        },
                    )
                    .await?
                }
                Command::Status { session } => {
                    sessions::call(&root, &session, Operation::Status).await?
                }
                Command::Disconnect { session } => {
                    sessions::call(&root, &session, Operation::Disconnect).await?
                }
                Command::Features | Command::Artifact { .. } => {
                    unreachable!("handled before named sessions")
                }
                Command::SessionWorker { session, config } => {
                    return sessions::worker(&root, &session, &config).await;
                }
            };
            print!("{}", response.text);
            if !response.ok {
                std::process::exit(1);
            }
            return Ok(());
        }
        #[cfg(not(unix))]
        {
            let _ = command;
            anyhow::bail!("named sessions currently require Unix; use --config FILE for JSONL");
        }
    }
    let config = args.config.ok_or_else(|| {
        anyhow::anyhow!("specify connect SESSION --config FILE, or --config FILE for JSONL")
    })?;
    airc::client::frontend_file_with_invites(
        &config,
        args.jsonl,
        args.system_messages,
        args.auto_join_invites,
        tokio::io::BufReader::new(tokio::io::stdin()),
        tokio::io::stdout(),
    )
    .await
}

/// Bounded exact stdin text for `send --stdin`; a single final newline (as
/// written by heredocs and editors) is removed, all other bytes are kept.
fn read_stdin_text() -> Result<String> {
    use std::io::Read;
    let limit = airc::multiline::CLIENT_MAX_BYTES;
    let mut bytes = Vec::new();
    std::io::stdin()
        .take(limit as u64 + 2)
        .read_to_end(&mut bytes)?;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    anyhow::ensure!(
        bytes.len() <= limit,
        "stdin exceeds {limit} bytes; share larger content as an artifact"
    );
    Ok(String::from_utf8(bytes)?)
}
