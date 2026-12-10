# W9 privacy compliance map (synthetic PII demo)

**Scope.** Week 9 and M8 use synthetic customer-profile data only. Reserved test values are generated in process and are never logged. This page maps the controls to the current official texts reviewed on 2026-12-10. It is an engineer's reading, not legal advice.

## 1. Current legal texts and status

| Text | Status on 2026-12-10 | Provisions used | Official source |
|---|---|---|---|
| Law 91/2025/QH15, Personal Data Protection Law | In force from 2026-01-01 | Art. 20 cross-border transfer; Art. 23 breach notices; Art. 39 transition | [Government record](https://vanban.chinhphu.vn/?docid=214590&pageid=27160), [signed text](https://datafiles.chinhphu.vn/cpp/files/vbpq/2025/7/91qh.signed.pdf) |
| Decree 356/2025/NĐ-CP | In force from 2026-01-01 | Arts. 28–29 notice content and special location/biometric incidents; Art. 42(2) Decree 13 repeal | [Government record](https://vanban.chinhphu.vn/?docid=216387&pageid=27160&typegroupid=4), [signed text](https://datafiles.chinhphu.vn/cpp/files/vbpq/2026/01/356-nd.signed.pdf) |
| Decree 13/2023/NĐ-CP | Ceased to have general effect on 2026-01-01 | Only the specific Law 91 Art. 39 transition applies | [Decree 356, Art. 42](https://datafiles.chinhphu.vn/cpp/files/vbpq/2026/01/356-nd.signed.pdf) |
| Decree 330/2026/NĐ-CP | In force from 2026-08-19; cybersecurity and personal-data administrative penalties | Penalty crosswalk is outside the M8 A7 procedure | [Government record](https://vanban.chinhphu.vn/?classid=1&docid=219266&pageid=27160&typegroupid=4), [Gazette record](https://congbao.chinhphu.vn/van-ban/nghi-dinh-so-330-2026-nd-cp-470339/67933.htm) |
| Decree 363/2026/NĐ-CP | In force from 2026-11-11; general data-sector administrative penalties | Art. 1(2) excludes conduct within the separate Decree 330 cybersecurity/personal-data scope | [Gazette record](https://congbao.chinhphu.vn/van-ban/nghi-dinh-so-363-2026-nd-cp-470550.htm) |

The official records checked on 2026-12-10 showed no later amendment to the cited Law 91 Articles 23/39 or Decree 356 Articles 28/29/42. This bounded search is not a legal opinion. The full provision-by-provision record and short verified excerpts are in [`../governance/legal_sources.md`](../governance/legal_sources.md).

### A7 breach notification

Law 91 Article 23(1) is conditional. It gives a 72-hour deadline from **discovery** when a discovered violation may harm national defense, national security, public order/safety, or infringe a data subject's life, health, honor, dignity, or property. The named actor sends the notice to the specialized personal-data-protection authority. A processor that discovers a violation must promptly notify its controller/controller-processor.

Article 23(2) requires controllers and controller-processors to make an incident record and coordinate with the authority. Article 23(3) lists additional notification situations, including discovered violations, wrong-purpose or contrary-to-agreement processing, and failure to secure data-subject rights, but does not state a general 72-hour deadline. Do not reuse Decree 13's historical deadline as a universal current rule.

Decree 356 Article 28 specifies notice content and allows submission to the specialized authority or National Portal using Form 08; it does not add a general deadline. Article 29 applies a separate 72-hour notice to affected subjects for location/biometric incidents and requires incident records to be retained for at least five years after remediation. The operational A7 steps are in [`runbooks/PERSONAL_DATA_BREACH.md`](runbooks/PERSONAL_DATA_BREACH.md). The M8 lab sent no notice.

## 2. Obligation → control → evidence

| Obligation | Technical control | Evidence | Status |
|---|---|---|---|
| Lawful basis and purpose limitation | W9 classification and dbt metadata require declared purpose and retention; consent capture is outside this synthetic lab | `governance/classification.yml`; W9 classification tests | Control defined; consent capture not exercised |
| Data minimisation | Safe profile mart exposes a token, masked email, age band, and province; M8 gold excludes raw identifiers | dbt safe-model schema; [`M8.1 erasure receipt`](../evidence/m8/m8_1_erasure_receipt.md) | PASS for synthetic fixture |
| Basic/sensitive classification | W9 classes, policy tags, and masks; M8 fixture fields are marked synthetic | W9 access proof and classification tests | PASS for synthetic fixture |
| Security and pseudonymisation | W9 uses HMAC and restricted controls; M8 uses an ephemeral process-only fixture key and parameterized tokens | W9 access evidence; M8 offline tests and receipt | PASS for synthetic fixture |
| Leak prevention | CI guard blocks direct-PII public columns | W9 F13 fixture and existing workflow | PASS for tested guard |
| Data-subject access/deletion | M8 deletes the subject from raw, bronze, staging, gold, and every SCD2 version; verifies control parity, idempotency, and fixed-time historical counts | [`erasure drill`](../governance/erasure_drill.md), [`M8.1 receipt`](../evidence/m8/m8_1_erasure_receipt.md) | LOGICAL_PURGE_CONFIRMED; residual retention disclosed |
| Incident notification | A7 runbook separates conditional authority notification from the special location/biometric subject notice | [`A7 runbook`](runbooks/PERSONAL_DATA_BREACH.md), [`legal source register`](../governance/legal_sources.md) | Source-verified engineer mapping; legal review for production remains pending |
| Cross-border transfer | The configured US region is a cross-border scenario for real Vietnamese personal data; M8 stores synthetic data only | [`residency note`](../governance/residency.md) | Not a production compliance determination |
| Retention | M8 sets explicit 14-day table and ingestion-partition expiry; production retention is a separate policy decision | [`retention note`](../governance/retention.md), M8 receipt | Metadata verified; timed expiry pending |
| Impact assessment | This mapping and RFC record design considerations; they do not constitute a completed production assessment | [`RFC-001`](RFC-001-weather-pipeline-reliability.md) | Draft; production review pending |

## 3. Review questions for production

1. Counsel must confirm the application of Article 23's conditional trigger to the facts of any real incident and verify the current portal route when a notice is required.
2. A data owner must decide whether real data belongs in a Vietnam-hosted region or whether an assessed cross-border arrangement is appropriate.
3. The controller must assign operational owners and approve a production retention schedule before real-data processing.
