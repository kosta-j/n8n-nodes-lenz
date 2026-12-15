// Release bar: the node reads only the `2026-10-11` shape, and every node
// version returns, byte for byte (key order included), what a version 1.3 node
// returned for the same response in 0.9.1 (with #82-#85), the release that still read both
// shapes (canonical-output.fixtures.ts, recorded from it). That covers the
// items with Continue On Fail on, the message thrown with it on, and what a
// workflow shows for a refusal with it off.
import { sleep } from 'n8n-workflow';

jest.mock('n8n-workflow', () => ({
	...jest.requireActual('n8n-workflow'),
	sleep: jest.fn(async () => {}),
}));

import { canonicalCases } from './canonical-bodies.fixtures';
import { canonicalOutput } from './canonical-output.fixtures';
import { runRecordedCase, thrownBy } from './recorded-harness';

void sleep;

const VERSIONS = [1, 1.1, 1.2, 1.3, 1.4];

// Operations whose recorded responses come from surviving canonical endpoints.
// Legacy operations (assess, verify*, *Verification*, select, checkCitations,
// getCitationCheck) now route internally onto canonical /check, /checks, and /review
// ahead of the Feb 1, 2027 sunset and are covered by canonical-endpoint tests.
const CANONICAL_RECORDED_OPS = new Set(['usage', 'webhookSecret', 'extract', 'reviewDraft', 'getReview']);

describe('every node version gives the 0.9.1 version 1.3 output on canonical endpoints', () => {
	const names = Object.keys(canonicalCases).filter((n) =>
		CANONICAL_RECORDED_OPS.has(canonicalCases[n].operation),
	);

	it('covers every canonical recorded case', () => {
		expect(names.length).toBeGreaterThan(100);
		for (const name of names) {
			expect(canonicalOutput[name]).toBeDefined();
		}
	});

	const cases = VERSIONS.flatMap((version) => names.map((name) => [version, name] as const));

	it.each(cases)('version %s: %s', async (version, name) => {
		const expected = canonicalOutput[name];
		const sent: string[] = [];
		let ok: unknown = null;
		let threw: string | null = null;
		try {
			ok = await runRecordedCase(canonicalCases[name], version, sent);
		} catch (error) {
			threw = String((error as Error).message);
		}
		expect(sent.filter((v) => v !== '2026-10-11')).toEqual([]);
		expect(JSON.stringify({ ok, threw })).toBe(JSON.stringify({ ok: expected.ok, threw: expected.threw }));
		if (canonicalCases[name].status >= 400) {
			expect(JSON.stringify(await thrownBy(canonicalCases[name], version))).toBe(
				JSON.stringify(expected.thrown),
			);
		} else {
			expect(expected.thrown).toBeNull();
		}
	});
});
