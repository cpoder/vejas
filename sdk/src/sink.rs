//! The sink loop every sink driver runs.

use std::collections::HashSet;
use std::time::Instant;

use crate::bus;
use crate::dlq::to_dlq;
use crate::envelope::{Carries, Envelope, Sends};
use crate::hop::{summarize, trace_preview, HopEvent};
use crate::pull::ack_wait;
use crate::span::{now_nanos, Kind, Span};
use crate::trace;
use crate::{Ctx, MAX_DELIVERIES};

/// What a sink does with one message: see [`Ctx::consume`].
type Handler<'a> = dyn Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed> + 'a;
/// Why a sink does not send a header a flow set, or None when it does.
type LeavesOut<'a> = dyn Fn(&str) -> Option<&'static str> + 'a;

/// Why a sink did not deliver one message.
#[derive(Debug, PartialEq, Eq)]
pub enum Failed {
    /// A later delivery may go through: the system is down, it answered an
    /// error. The message is tried again, and parked in the dead-letter
    /// queue past `MAX_DELIVERIES`.
    Again(String),
    /// No later delivery can change it (a header value HTTP cannot carry): the
    /// message is parked in the dead-letter queue at once, with the reason.
    Lasting(String),
}

impl From<String> for Failed {
    fn from(error: String) -> Failed {
        Failed::Again(error)
    }
}

impl From<&str> for Failed {
    fn from(error: &str) -> Failed {
        Failed::Again(error.to_string())
    }
}

impl Ctx {
    /// The sink loop: a durable pull consumer on `subject`, one call of
    /// `handler` per message; ack on Ok, nak on Err, and past
    /// `MAX_DELIVERIES` the message goes to the dead-letter queue.
    ///
    /// `handler` does the side effect for one message and gets the trace
    /// context to hand on (ADR-0034): an HTTP sink sends it as `traceparent`,
    /// an exec sink as `TRACEPARENT` in the child's environment, so a
    /// downstream system that traces hangs its spans under the sink's. It may
    /// return what the downstream answered: the events ring shows its
    /// beginning (rejected facts, skips…), the trace record keeps it whole.
    pub fn consume(
        &self,
        subject: &str,
        handler: impl Fn(&[u8], &trace::Context) -> Result<Option<String>, String>,
    ) -> Result<(), String> {
        let sends = if self.body_alone() { Sends::Body } else { Sends::Parts(Carries::NOTHING) };
        self.consume_with(subject, sends, None, &|data, _, trace| handler(data, trace).map_err(Failed::Again))
    }

    /// The same loop for a sink that has a place for some of what a message
    /// carries beside its body (ADR-0042, ADR-0043): `handler` gets the parts
    /// of the key, headers, time and id the message came with that `sends`
    /// says the sink sends ([`Ctx::sends`]). A part a flow set that the sink
    /// does not send is named on its hop, never dropped in silence; with
    /// [`Sends::Body`] (`OPTIONS = "body"`) the sink sends the body alone,
    /// knowingly, and nothing is named. A [`Failed::Lasting`] failure is a
    /// dead letter at once.
    pub fn consume_carrying(
        &self,
        subject: &str,
        sends: Sends,
        handler: impl Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, None, &handler)
    }

    /// The same loop for a sink that sends the headers a flow set, but some:
    /// `leaves_out` says why it does not send one, or None when it does. A
    /// header it leaves out is named on the hop (`header <name>`) and once
    /// on the log with the reason, never dropped in silence (ADR-0043, point
    /// 3); `handler` gets the headers it sends.
    pub fn consume_carrying_but(
        &self,
        subject: &str,
        sends: Sends,
        leaves_out: impl Fn(&str) -> Option<&'static str>,
        handler: impl Fn(&[u8], &Envelope, &trace::Context) -> Result<Option<String>, Failed>,
    ) -> Result<(), String> {
        self.consume_with(subject, sends, Some(&leaves_out), &handler)
    }

    /// Whether this sink's manifest asks for the body alone (`OPTIONS = "body"`).
    pub fn body_alone(&self) -> bool {
        self.config.str("OPTIONS").is_some_and(|o| o.trim().eq_ignore_ascii_case("body"))
    }

    /// What this sink sends beside a message's body (ADR-0043, point 3): what
    /// its manifest's `OPTIONS` declares among the parts its driver has a
    /// place for (`can`), else `default`.
    pub fn sends(&self, can: Carries, default: Carries) -> Result<Sends, String> {
        Ok(Carries::declared(self.config.str("OPTIONS").as_deref(), can)?.unwrap_or(Sends::Parts(default)))
    }

    /// The loop itself, compiled once for every sink: a closure per driver
    /// would compile it again for each (see the note in `bus`).
    fn consume_with(
        &self,
        subject: &str,
        sends: Sends,
        leaves_out: Option<&LeavesOut>,
        handler: &Handler,
    ) -> Result<(), String> {
        let ctx = self;
        // said once on the log, on every hop in the record and the events;
        // a header left out, once for each of its first 64 names
        let mut said_not_sent = false;
        let mut said_left_out: HashSet<String> = HashSet::new();
        let js = ctx.jetstream()?;
        let durable = ctx.name.replace([':', '.', '-'], "_");
        let filter = [subject.to_string()];
        let _ = js.create_pull_consumer(&ctx.stream, &durable, &filter, ack_wait(), None);
        let sub = js.pull_durable(&ctx.stream, &durable, Some(subject))?;
        eprintln!("[{}] consuming {subject}", ctx.name);
        // The span of one delivery: kind CLIENT, as the runtime is the client of
        // the system the sink delivers to.
        let sink_span = |hop: &trace::Hop, msg: &bus::Message, start_nanos: u128, not_sent: &[String]| {
            let mut span = Span::hop(hop, Kind::Client, &ctx.name, start_nanos).messaging("process", &msg.subject);
            if !not_sent.is_empty() {
                span = span.attr("vejas.not_sent", not_sent.join(","));
            }
            if let Some(d) = msg.delivery() {
                span = span
                    .attr("messaging.message.id", d.stream_seq.to_string())
                    .attr("vejas.delivery.attempt", d.delivered);
                if let Some(died) = d.replay_of {
                    span = span.attr("vejas.replay_of", died.to_string());
                }
            }
            span
        };
        loop {
            if !ctx.alive() {
                return Ok(());
            }
            for msg in sub.round()? {
                if !ctx.alive() {
                    // stopped mid-batch: leave the message un-acked, it redelivers
                    return Ok(());
                }
                // the replay of another unit's dead letter (ADR-0015 Amendment C)
                if msg.replay_elsewhere(&ctx.name) {
                    let _ = msg.ack();
                    continue;
                }
                let hop = trace::Hop::begin(trace::of(&msg));
                let carried = hop.context();
                let preview = trace_preview(&msg.data);
                // what the message came with, which its dead letter keeps
                let kept = msg.envelope();
                let (mut envelope, parts_not_sent) = match sends {
                    Sends::Body => (Envelope::default(), Vec::new()),
                    // what a flow set that this sink has no place for
                    Sends::Parts(parts) => (kept.sent_by(parts), kept.not_carried(parts)),
                };
                if !parts_not_sent.is_empty() && !said_not_sent {
                    said_not_sent = true;
                    eprintln!("[{}] {}", ctx.name, not_sent_line(&parts_not_sent, subject));
                }
                let mut not_sent: Vec<String> = parts_not_sent.iter().map(|part| part.to_string()).collect();
                if let Some(leaves_out) = leaves_out {
                    envelope.headers.retain(|(name, _)| {
                        let Some(why) = leaves_out(name) else { return true };
                        if said_left_out.len() < 64 && said_left_out.insert(name.to_ascii_lowercase()) {
                            eprintln!("[{}] the header {name} of the messages on {subject} is not sent: {why} (said once a header)", ctx.name);
                        }
                        not_sent.push(format!("header {name}"));
                        false
                    });
                }
                let t0 = Instant::now();
                let start_nanos = now_nanos();
                match handler(&msg.data, &envelope, &carried) {
                    Ok(response) => {
                        let latency = t0.elapsed();
                        let span = ctx
                            .host
                            .wants(hop.sampled, false)
                            .then(|| sink_span(&hop, &msg, start_nanos, &not_sent));
                        ctx.host.hop(HopEvent {
                            unit: &ctx.name,
                            subject,
                            trace: Some(&hop),
                            preview,
                            summary: response.as_deref().and_then(|r| summarize(r.as_bytes())),
                            span,
                            input: Some(&msg.data),
                            answer: response.as_deref(),
                            latency: Some(latency),
                            delivery: msg.delivery(),
                            envelope: Some(&kept),
                            not_sent: not_sent.clone(),
                            ..HopEvent::default()
                        });
                        let _ = msg.ack();
                    }
                    Err(failed) => {
                        let latency = t0.elapsed();
                        // poison guard: give up after MAX_DELIVERIES attempts,
                        // or at once when no delivery could change it
                        let delivery = msg.delivery();
                        let delivered = delivery.as_ref().map(|i| i.delivered).unwrap_or(1);
                        let (e, lasting) = match failed {
                            Failed::Again(e) => (e, false),
                            Failed::Lasting(e) => (e, true),
                        };
                        // Poison: park it in the DLQ, then ack — publish before ack
                        // so it is never lost (ADR-0015). On DLQ failure, nak.
                        let parked = (lasting || delivered >= MAX_DELIVERIES)
                            .then(|| to_dlq(&js, &ctx.name, subject, delivered, &e, &msg.data, "", Some(&carried), delivery.as_ref().map(bus::Delivery::message), &durable, &kept));
                        let (ring_error, dead_lettered) = match &parked {
                            Some(Ok(())) if lasting => {
                                eprintln!("[{}] {e} -> DLQ at once: no delivery could change it", ctx.name);
                                (format!("{e} — dead-lettered at once: no delivery could change it"), true)
                            }
                            Some(Ok(())) => {
                                eprintln!("[{}] {e} -> DLQ after {delivered} deliveries", ctx.name);
                                (format!("{e} — dead-lettered after {delivered} deliveries"), true)
                            }
                            Some(Err(de)) => {
                                eprintln!("[{}] {e} -> DLQ publish failed ({de}); nak", ctx.name);
                                (format!("{e} — DLQ publish failed: {de}"), false)
                            }
                            None => {
                                eprintln!("[{}] {e} -> nak", ctx.name);
                                (e.clone(), false)
                            }
                        };
                        let span = ctx.host.observing().then(|| {
                            let span = sink_span(&hop, &msg, start_nanos, &not_sent);
                            let span = if dead_lettered { span.attr("vejas.dlq", true) } else { span };
                            span.failed(e)
                        });
                        ctx.host.hop(HopEvent {
                            unit: &ctx.name,
                            subject,
                            trace: Some(&hop),
                            error: Some(ring_error),
                            preview,
                            span,
                            input: Some(&msg.data),
                            latency: Some(latency),
                            dead_lettered,
                            delivery,
                            envelope: Some(&kept),
                            not_sent,
                            ..HopEvent::default()
                        });
                        if dead_lettered {
                            let _ = msg.ack();
                        } else {
                            let _ = msg.nak();
                        }
                    }
                }
            }
        }
    }
}

/// What the log says once of the parts a sink does not send: "the key of the
/// messages on vx.a is not sent", "the key and the time … are".
fn not_sent_line(parts: &[&str], subject: &str) -> String {
    let each: Vec<String> = parts.iter().map(|part| format!("the {part}")).collect();
    let named = match each.as_slice() {
        [rest @ .., last] if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        _ => each.concat(),
    };
    let (verb, them) = if parts.len() == 1 { ("is", "it") } else { ("are", "them") };
    format!(
        "{named} of the messages on {subject} {verb} not sent: this sink does not send {them} as its manifest stands (its OPTIONS names what it sends; OPTIONS = \"body\" sends the body alone, knowingly)"
    )
}

#[cfg(test)]
mod tests {
    use super::not_sent_line;

    #[test]
    fn one_part_is_not_sent_and_two_are() {
        assert_eq!(
            not_sent_line(&["key"], "vx.a"),
            "the key of the messages on vx.a is not sent: this sink does not send it as its manifest stands (its OPTIONS names what it sends; OPTIONS = \"body\" sends the body alone, knowingly)"
        );
        assert!(not_sent_line(&["key", "time"], "vx.a").starts_with("the key and the time of the messages on vx.a are not sent"));
        assert!(not_sent_line(&["key", "headers", "time"], "vx.a").starts_with("the key, the headers and the time of"));
    }
}
