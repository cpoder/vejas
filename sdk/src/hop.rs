//! What a connector reports of each hop, and who records it (ADR-0034,
//! ADR-0038): the events ring the panel reads, the span the trace record and
//! the exporter take, the metrics.

use std::time::Duration;

use crate::bus;
use crate::envelope::Envelope;
use crate::hold::{held_span, Held};
use crate::span::{now_nanos, Kind, Span};
use crate::trace;
use crate::Ctx;

/// What records the hops of a connector. The runtime's host writes them to
/// its events ring, its trace record and its metrics; a standalone
/// connector's host hands them to the runtime that runs it, which records
/// them through the same path.
pub trait Host: Send + Sync {
    /// Does anything take a hop's span: an exporter, or the trace record?
    fn observing(&self) -> bool;
    /// Is this hop's span worth building: something takes spans, and the
    /// sampler kept the trace or the hop failed (failures are always kept).
    fn wants(&self, sampled: bool, failed: bool) -> bool {
        (sampled || failed) && self.observing()
    }
    /// Record one hop.
    fn hop(&self, hop: HopEvent<'_>);
    /// Show that `unit` holds while a system is down (ADR-0040): called when
    /// the hold starts, before each of its waits, and once as it ends
    /// ([`Held::over`]). Default: nothing is shown.
    fn hold(&self, _unit: &str, _held: &Held) {}
    /// Show why `unit` waits for the bus, with messages in hand or none; None
    /// once it does no more: it is shown as it was before. Default: nothing
    /// is shown.
    fn waits(&self, _unit: &str, _why: Option<&str>) {}
    /// Say what `unit` cannot do while it goes on with the rest, under a
    /// `key` of its own; None once it can. Each lasts until it is said to be
    /// over, or until the unit's run ends. Default: nothing is shown.
    fn trouble(&self, _unit: &str, _key: &str, _why: Option<&str>) {}
    /// Say that `unit` does its work: it has reached what it reads from or
    /// writes to. A driver says it once a run. Default: nothing is kept.
    fn works(&self, _unit: &str) {}
    /// The subjects that `unit` reads, as it starts to. Default: nothing is
    /// kept.
    fn reads(&self, _unit: &str, _subjects: &[String]) {}
    /// A digest of the manifest the unit runs, which a schedule it keeps is
    /// tied to. Default: none.
    fn manifest(&self) -> &str {
        ""
    }
}

/// One hop a connector made: what is recorded of it.
#[derive(Default)]
pub struct HopEvent<'a> {
    /// The connector that made it.
    pub unit: &'a str,
    /// The subject it published to or consumed from.
    pub subject: &'a str,
    /// Its place in a trace. None for what happens outside one: a reply a
    /// request/reply connector sends, a failure before anything is published.
    pub trace: Option<&'a trace::Hop>,
    /// None when it worked; otherwise what went wrong, as the events ring
    /// shows it.
    pub error: Option<String>,
    /// The subjects it published to.
    pub emits: Vec<String>,
    /// The beginning of its input, for the events ring.
    pub preview: String,
    /// The beginning of what the downstream system answered, for the ring.
    pub summary: Option<String>,
    /// Its span, when something takes one (see [`Host::wants`]).
    pub span: Option<Span>,
    /// The payload it carried, which the trace record keeps with the span.
    pub input: Option<&'a [u8]>,
    /// What the downstream system answered, whole, for the trace record.
    pub answer: Option<&'a str>,
    /// How long a delivery took, for the metrics; sinks report it.
    pub latency: Option<Duration>,
    /// The delivery was parked in the dead-letter queue.
    pub dead_lettered: bool,
    /// The JetStream delivery a sink consumed: which message, which attempt.
    /// The ring tells a retry from another message of the same trace by it.
    pub delivery: Option<bus::Delivery>,
    /// The key, headers, time and id the message carried (ADR-0042): the
    /// record shows them, masked as the payload is.
    pub envelope: Option<&'a Envelope>,
    /// The parts of it the sink has no place for and did not send, and the
    /// headers a flow set that it left out, as `header <name>` (ADR-0043).
    pub not_sent: Vec<String>,
}

/// The beginning of a payload, as the events ring shows it.
pub fn trace_preview(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).chars().take(160).collect()
}

/// What a sink's downstream answered, whole. The trace record scrubs it before
/// it cuts it, so a JSON answer is still JSON when its credentials are masked;
/// the events ring keeps `summarize` of it.
pub fn answer_text(bytes: Vec<u8>) -> Option<String> {
    let text = String::from_utf8(bytes)
        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
    (!text.trim().is_empty()).then_some(text)
}

/// A sink's response-body summary (what the downstream API answered).
pub fn summarize(bytes: &[u8]) -> Option<String> {
    let s = String::from_utf8_lossy(bytes);
    let s = s.trim();
    if s.is_empty() {
        None
    } else {
        Some(s.chars().take(200).collect())
    }
}

/// Publish what a source let in, as the first hop of its trace (ADR-0034): a
/// new trace, or the caller's when the request carried one. The message
/// carries the trace on; the hop's span is a PRODUCER (a SERVER for http-in),
/// and the host records the publish or its failure. [`Ctx::publish`] is the
/// same for a driver's own thread; this form serves a thread that holds the
/// host and the name without the context.
pub fn publish(
    host: &dyn Host,
    unit: &str,
    js: &bus::JetStream,
    subject: &str,
    bytes: &[u8],
    incoming: Option<trace::Context>,
    kind: Kind,
) -> (trace::Hop, Result<u64, String>) {
    publish_with(host, unit, js, subject, bytes, incoming, kind, &Envelope::default())
}

/// [`publish`], with what the source's protocol gave beside the body: its
/// key, headers, time or id (ADR-0042, point 4).
#[allow(clippy::too_many_arguments)]
pub fn publish_with(
    host: &dyn Host,
    unit: &str,
    js: &bus::JetStream,
    subject: &str,
    bytes: &[u8],
    incoming: Option<trace::Context>,
    kind: Kind,
    envelope: &Envelope,
) -> (trace::Hop, Result<u64, String>) {
    let (hop, published) = publish_answered(host, unit, js, subject, bytes, incoming, kind, envelope);
    (hop, published.map(|stored| stored.sequence).map_err(|refusal| refusal.error))
}

/// [`publish_with`], saying whether the bus had a message of this id, and
/// whether a later try may store what was refused.
#[allow(clippy::too_many_arguments)]
pub fn publish_answered(
    host: &dyn Host,
    unit: &str,
    js: &bus::JetStream,
    subject: &str,
    bytes: &[u8],
    incoming: Option<trace::Context>,
    kind: Kind,
    envelope: &Envelope,
) -> (trace::Hop, Result<bus::Stored, bus::Refusal>) {
    let hop = trace::Hop::begin(incoming);
    let start_nanos = now_nanos();
    // what a source lets in waits while the room left is for what flows send
    let published = match js.bus().kept_from_sources(subject) {
        Some(error) => Err(bus::Refusal { error, lasting: false }),
        None => js.publish_answered(subject, bytes, &hop.context(), envelope),
    };
    let error = published.as_ref().err().map(|refusal| format!("publish: {}", refusal.error));
    let span = host.wants(hop.sampled, error.is_some()).then(|| {
        let mut span = Span::hop(&hop, kind, unit, start_nanos).messaging("send", subject);
        if kind == Kind::Server {
            span = span.attr("http.request.method", "POST");
        }
        match &error {
            None => span,
            Some(e) => span.failed(e.clone()),
        }
    });
    let sent = error.is_none();
    host.hop(HopEvent {
        unit,
        subject,
        trace: Some(&hop),
        error,
        emits: if sent { vec![subject.to_string()] } else { Vec::new() },
        preview: if sent { trace_preview(bytes) } else { String::new() },
        span,
        input: Some(bytes),
        envelope: (!envelope.is_empty()).then_some(envelope),
        ..HopEvent::default()
    });
    (hop, published)
}

/// The hop a sink's held message has from the start of its hold (ADR-0040),
/// beside the one its delivery ends with: a child of the message's hop,
/// failed, and marked `vejas.hold`.
#[allow(clippy::too_many_arguments)]
pub fn held(
    host: &dyn Host,
    unit: &str,
    message: &trace::Context,
    subject: &str,
    data: &[u8],
    delivery: Option<bus::Delivery>,
    envelope: &Envelope,
    why: String,
) {
    let hop = message.child();
    let span = host.wants(hop.sampled, true).then(|| {
        let span = Span::hop(&hop, Kind::Client, unit, now_nanos()).messaging("process", subject);
        held_span(span.delivery(delivery.as_ref()), &why)
    });
    host.hop(HopEvent {
        unit,
        subject,
        trace: Some(&hop),
        error: Some(why),
        preview: trace_preview(data),
        span,
        input: Some(data),
        delivery,
        envelope: (!envelope.is_empty()).then_some(envelope),
        ..HopEvent::default()
    });
}

impl Ctx {
    /// Publish what this source let in: see [`publish`].
    pub fn publish(
        &self,
        js: &bus::JetStream,
        subject: &str,
        bytes: &[u8],
        incoming: Option<trace::Context>,
        kind: Kind,
    ) -> (trace::Hop, Result<u64, String>) {
        publish(&*self.host, &self.name, js, subject, bytes, incoming, kind)
    }

    /// A source-side failure worth showing in the panel: the remote side
    /// refused, the command failed.
    pub fn failed(&self, subject: &str, err: String) {
        self.host.hop(HopEvent { unit: &self.name, subject, error: Some(err), ..HopEvent::default() });
    }

    /// A reply that went out, in the events ring (the panel's "is it flowing?").
    pub fn replied(&self, subject: &str, bytes: &[u8]) {
        self.host.hop(HopEvent {
            unit: &self.name,
            subject,
            emits: vec![subject.to_string()],
            preview: trace_preview(bytes),
            ..HopEvent::default()
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::span::Attr;

    #[derive(Default)]
    struct Spans(Mutex<Vec<Span>>);

    impl Host for Spans {
        fn observing(&self) -> bool {
            true
        }
        fn hop(&self, hop: HopEvent<'_>) {
            self.0.lock().unwrap().extend(hop.span);
        }
    }

    #[test]
    fn the_hop_of_a_hold_names_its_delivery() {
        let spans = Spans::default();
        let delivery = bus::Delivery { delivered: 3, number: 9, stream_seq: 42, replay_of: Some(7), stored: None, replay_stored: None, more: 0 };
        let message = trace::Hop::begin(None).context();
        held(&spans, "crm", &message, "vx.crm", b"{}", Some(delivery), &Envelope::default(), "down".into());
        let spans = spans.0.lock().unwrap();
        let attr = |key| spans[0].attrs.iter().find(|(k, _)| *k == key).map(|(_, v)| match v {
            Attr::Str(s) => s.clone(),
            Attr::Int(n) => n.to_string(),
            _ => String::new(),
        });
        assert_eq!(attr("messaging.message.id").as_deref(), Some("42"));
        assert_eq!(attr("vejas.delivery.attempt").as_deref(), Some("3"));
        assert_eq!(attr("vejas.replay_of").as_deref(), Some("7"));
    }
}
