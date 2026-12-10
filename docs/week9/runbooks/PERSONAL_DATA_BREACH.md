# Personal-data breach response — A7 engineering steps

**Status:** source-verified engineer's reading; production legal review pending. This synthetic lab sent no authority or data-subject notice.

## Triage and clock

1. The responder records the earliest verified **discovery time** in UTC, the person/team that discovered the issue, the systems involved, and the evidence preserved. Do not substitute the incident's occurrence time for the discovery trigger.
2. Notify the assigned Privacy Incident Lead and the controller immediately. If a processor discovers the violation, Law 91 Article 23(1) requires prompt notice to the controller/controller-processor; the control party owns the authority decision and notification.
3. Check whether the discovered violation may harm national defense, national security, public order/safety, or infringe a data subject's life, health, honor, dignity, or property. If so, the controller/controller-processor/third party must notify the specialized personal-data-protection authority within 72 hours from discovery under Law 91 Article 23(1).
4. Law 91 Article 23(3) also lists other authority-notification situations (including discovered violations, wrong-purpose/contrary-to-agreement processing, and failure to secure data-subject rights). That clause does not state a general deadline. Ask privacy counsel to determine whether another current law sets one; do not automatically apply 72 hours to every event.
5. For a location or biometric-data incident, Decree 356 Article 29 separately requires notice to affected data subjects within 72 hours from discovery and a report to the authority under Article 28. Retain the incident file for at least five years after remediation.

## Submission and records

The authority recipient is the specialized personal-data-protection authority under the Ministry of Public Security, or the National Portal route allowed by Decree 356 Article 28. Re-check the official portal submission route at incident time. Decree 356 Article 28/Form 08 covers the incident description and timeline/location, involved organizations/people, data types and counts, privacy contact, possible harms, and mitigation actions.

Preserve discovery timestamps, incident minutes, scope and harm assessment, authority/processor communications, the submitted Form 08, affected-subject messages where Article 29 applies, remediation decisions, and follow-up evidence. Keep the record of each decision and who approved it. Do not place raw personal data or secrets in general incident channels.

This runbook is an engineering checklist, not legal advice. See [`legal_sources.md`](../../governance/legal_sources.md) for the official provisions, scope, and retrieval date. It was not exercised against a real incident.
