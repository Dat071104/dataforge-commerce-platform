// Edit the supplied workbook through artifact-tool; the runtime entry is supplied by the operator.
import fs from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

const [template, ledgerPath, output, imagePath] = process.argv.slice(2);
if (!template || !ledgerPath || !output || !imagePath || !process.env.ARTIFACT_TOOL_ENTRY) {
  throw new Error('Usage: node workbook.mjs TEMPLATE LEDGER OUTPUT IMAGES; set ARTIFACT_TOOL_ENTRY');
}
const { FileBlob, SpreadsheetFile } = await import(pathToFileURL(process.env.ARTIFACT_TOOL_ENTRY));
const allRows = JSON.parse(await fs.readFile(ledgerPath, 'utf8'));
const ledger = allRows.filter(row => row.scope === 'syllabus');
const goal = allRows.filter(row => row.scope === 'goal');
if (goal.length !== 1 || goal[0].id !== 'GOAL-OBJ' || goal[0].status !== 'PARTIAL') {
  throw new Error('goal must be a separate PARTIAL row');
}
const images = JSON.parse(await fs.readFile(imagePath, 'utf8'));
const book = await SpreadsheetFile.importXlsx(await FileBlob.load(template));
const sheet = book.worksheets.getItem('02_Syllabus_vs_ThucHien');
const before = sheet.getRange('A2:A58').values.flat();
const locations = new Map(before.map((id, index) => [id, index + 2]));
if (locations.size !== 57 || !locations.has('GOAL-OBJ')) throw new Error('unexpected template IDs');
const known = new Set(ledger.map(row => row.id));
if (ledger.length !== 57 || known.size !== 57 || !known.has('W8-05')) throw new Error('bad ledger');
const oldStatuses = new Map();
for (const row of ledger) {
  const number = locations.get(row.id) ?? 59;
  if (!locations.has(row.id)) {
    if (row.id !== 'W8-05') throw new Error(`missing template row ${row.id}`);
    sheet.getRange('A59:Q59').format.font = { name: 'Aptos', size: 10, color: '#243B53' };
    sheet.getRange('A59:Q59').format.wrapText = true;
    locations.set(row.id, number);
  }
  const oldStatus = sheet.getRange(`G${number}`).values[0][0] ?? '';
  oldStatuses.set(row.id, number === 59 ? 'MISSING' : oldStatus);
  sheet.getRange(`A${number}`).values = [[row.id]];
  sheet.getRange(`B${number}`).values = [[row.id.slice(0, 2)]];
  sheet.getRange(`D${number}`).values = [[row.requirement]];
  sheet.getRange(`G${number}`).values = [[row.status]];
  sheet.getRange(`H${number}:Q${number}`).clear({ applyTo: 'contents' });
  sheet.getRange(`H${number}:Q${number}`).values = [[
    row.evidence, '03_Code_DataForge/docs/SYLLABUS_COVERAGE.md', row.source_revision,
    '', '', '', row.remaining_gap, 'DRAFT: evidence scoped to the pinned revision', '', '',
  ]];
}
sheet.getRange('G2').values = [['PARTIAL']];
sheet.getRange('H2:Q2').clear({ applyTo: 'contents' });
sheet.getRange('H2:Q2').values = [[
  'Commerce synthetic; HR domain not implemented and mentor acceptance pending.',
  '03_Code_DataForge/docs/SYLLABUS_COVERAGE.md', ledger[0].source_revision,
  '', '', '', 'Pending H-18 domain decision; AI scope belongs to companion.', '', '', '',
]];
const summary = book.worksheets.getItem('00_TongQuan');
summary.getRange('A1').values = [['DRAFT — BÁO CÁO TIẾN ĐỘ W1–W9']];
summary.getRange('A7').values = [['ĐẾM STATUS — 57 SYLLABUS IDs; GOAL-OBJ tách riêng']];
for (let row = 8; row <= 13; row++) {
  summary.getRange(`B${row}`).formulas = [[`=COUNTIF('02_Syllabus_vs_ThucHien'!$G$3:$G$59,A${row})`]];
  summary.getRange(`C${row}`).values = [['57 syllabus IDs; GOAL-OBJ separately']];
}
summary.getRange('C14').formulas = [["=COUNTA('02_Syllabus_vs_ThucHien'!$A$3:$A$59)"]];
summary.getRange('D4').values = [[ledger[0].source_revision]];
summary.getRange('A18:A23').values = [
  ['Bản nháp gắn revision ở trên; chứng cứ v1 là lịch sử.'],
  ['Soak và unit cost cuối cùng chờ nghiệm thu; không phải hóa đơn.'],
  ['W9-04 còn PARTIAL; chưa quan sát expiry từng đối tượng.'],
  ['Ảnh lineage CI_FIXTURE, không đại diện quan sát trực tiếp.'],
  ['GOAL-OBJ, các checkpoint và xác nhận khóa học theo dõi riêng.'],
  ['W10–W12 / Capstone ngoài phạm vi DataForge; xem Meterproof.'],
];
summary.getRange('A26:A30').values = [
  ['W9-04 PARTIAL; chờ quan sát expiry từng đối tượng và giới hạn fail-safe.'],
  ['W7-02/06 chờ drill, alert và báo cáo soak cuối; không suy diễn kết quả.'],
  ['H-21: xác nhận bằng văn bản về GCP / synthetic / change-seq còn chờ.'],
  ['GOAL-OBJ PARTIAL; domain HR và các checkpoint chờ xác nhận.'],
  ['Đọc DRAFT, ledger, báo cáo, sheet 02, nguồn và image_provenance.json.'],
];
const milestone = book.worksheets.getItem('01_Milestone_BaoCao_Mentor');
const milestoneRows = allRows.filter(row => ['deliverable', 'checkpoint', 'later_scope'].includes(row.scope));
if (milestoneRows.length !== 16) throw new Error('expected 16 separately counted milestones');
for (let index = 0; index < milestoneRows.length; index++) {
  const row = milestoneRows[index];
  milestone.getRange(`F${index + 2}:H${index + 2}`).values = [[row.evidence, row.status, row.remaining_gap]];
}
const catalog = book.worksheets.getItem('09_DanhMuc_Anh');
const imageNames = catalog.getRange('B2:B56').values.flat();
for (const image of images) {
  const index = imageNames.indexOf(image.original);
  if (index < 0) throw new Error(`missing image catalogue row: ${image.original}`);
  const number = index + 2;
  catalog.getRange(`B${number}`).values = [[image.path.split('/').at(-1)]];
  catalog.getRange(`I${number}`).values = [[`Lịch sử v1; ${image.transform}; sha256 ${image.sha256}`]];
}
const changelog = book.worksheets.add('11_Changelog_v1_v2');
changelog.getRange('A1:E1').values = [['ID', 'v1', 'v2', 'Evidence', 'Reason / gap']];
changelog.getRange('A2:E58').values = ledger.map(row => [
  row.id, oldStatuses.get(row.id), row.status, row.evidence, row.remaining_gap,
]);
const xlsx = await SpreadsheetFile.exportXlsx(book);
await xlsx.save(output);
