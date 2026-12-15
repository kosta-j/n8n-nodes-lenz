// What a saved workflow sees change. Every node version asks for API version
// `2026-10-11`; until this release, versions 1 to 1.2 asked for `2026-08-05`
// and got the older shape. Against every recorded response, each node version
// returns what 0.8.0 returned for the same response in the older shape (the
// frozen output in output-0.8.0.fixtures.ts): every output key, with the same
// value. Keys the API adds (and `not_a_claim`, `rationale`) may appear beside
// them. The differences that remain are listed one by one in KNOWN, each with
// its reason, and the list must stay exact.
//
// What a workflow shows for a refusal with Continue On Fail off is pinned by
// canonical-output.test.ts; it equals the older shape's in every recorded case
// but one, a 405 for a request Lenz does not route (the older answer was not
// JSON, so n8n showed its generic text; this one is Lenz's JSON 405).
import { sleep } from 'n8n-workflow';
import type { IDataObject } from 'n8n-workflow';

jest.mock('n8n-workflow', () => ({
	...jest.requireActual('n8n-workflow'),
	sleep: jest.fn(async () => {}),
}));

import { canonicalCases } from './canonical-bodies.fixtures';
import { output080 } from './output-0.8.0.fixtures';
import { runRecordedCase } from './recorded-harness';

void sleep;

// Every place `actual` lacks a key `expected` has, or holds another value.
// Paths read like `[0].claims[1].verdict`. Keys only `actual` has are allowed,
// and retired output fields are excluded.
const RETIRED_FIELDS = new Set(['domain', 'entities', 'key_entities']);
// Deprecated review compat mutations retired in Phase 4 (reviews now read only
// canonical `result`, `triage`, `stats`, `warnings`, `findings`, `unchecked` and
// expose top-level `claim_limit_reached` / `citation_limit_reached`).
const RETIRED_REVIEW_PATHS = new Set([
	'.summary.claim_limit_reached',
	'.summary.citation_limit_reached',
]);
const RETIRED_REVIEW_CLAIM_RE =
	/^\[\d+\]\.claims\[\d+\]\.(assessment\.(error_code|hint|identified_claims)|verification\.modified_at)$/;

function differences(actual: unknown, expected: unknown, path = ''): string[] {
	if (Array.isArray(expected)) {
		if (!Array.isArray(actual) || actual.length !== expected.length) return [path];
		return expected.flatMap((v, i) => differences(actual[i], v, `${path}[${i}]`));
	}
	if (expected && typeof expected === 'object') {
		if (!actual || typeof actual !== 'object' || Array.isArray(actual)) return [path];
		return Object.entries(expected).flatMap(([k, v]) => {
			if (RETIRED_FIELDS.has(k)) return [];
			const nextPath = `${path}.${k}`;
			if (
				RETIRED_REVIEW_PATHS.has(nextPath.replace(/^\[\d+\]/, '')) ||
				RETIRED_REVIEW_CLAIM_RE.test(nextPath)
			) {
				return [];
			}
			return k in (actual as object)
				? differences((actual as IDataObject)[k], v, nextPath)
				: [nextPath];
		});
	}
	return actual === expected ? [] : [path];
}

const PROSE = 'a sentence the API words differently now; the code beside it is unchanged';
const CHAIN_ID =
	'the API sends no chain_id (an internal id, never pollable); the key stays, null';
const SAME_INSTANT =
	'recorded with created_at equal to completed_at, so no later day to report; the later-day rule is tested in api-shapes.test.ts';

const COLLAPSED =
	'the newer shape names the failure by its class (upstream_unavailable), where the older one named the cause (timeout, assessment_failed); the class and retryable beside it are unchanged';
const DOCS_LINK =
	'a failure now links the errors page for its class; the older shape sent null for these causes';
const UNREADABLE_PAGE =
	'an unreadable link on Extract is a 422 page_unreadable in the newer shape (the older shape answered the same 502 extraction_failed as a model failure), so the status, code and message differ';

const NO_RECORD =
	'a claim with no public record is its own verdict in the newer shape (not a pass, not a failure); the older shape reads the same answer as Mixed, low confidence, and the node says passed false for it';

const KNOWN: Record<string, Record<string, string>> = {
	assess__no_public_record_row: {
		'[0].claims[0].verdict': NO_RECORD,
		'[0].claims[0].confidence': NO_RECORD,
		'[0].claims[0].passed': NO_RECORD,
	},
	extract__locate_all_dropped: {
		'[0].locations': 'an empty list only when positions were asked for, which this node never does',
	},
	extract__not_a_claim_beside_claims: {
		'[0].status':
			'the older shape said not_a_claim beside a claim it returned; the API now says ready',
	},
	review__get_assessment_rows_full_fields: {
		'[0].claims[1].assessment.failure.failure_reason': COLLAPSED,
		'[0].claims[1].assessment.failure.docs_url': DOCS_LINK,
		'[0].failures[0].failure.failure_reason': COLLAPSED,
		'[0].failures[0].failure.docs_url': DOCS_LINK,
	},
	review__get_failed_every_assessment_failed: {
		'[0].failure.hint': PROSE,
		'[0].failure.failure_reason': COLLAPSED,
	},
	extract__url_fetch_502_unreadable: {
		'[0].code': UNREADABLE_PAGE,
		'[0].error': UNREADABLE_PAGE,
		'[0].status_code': UNREADABLE_PAGE,
	},
	verify__idempotency_key_replay: { '[0].chain_id': CHAIN_ID },
	verify__implicit_repeat_replay: { '[0].chain_id': CHAIN_ID },
	verify__submit_202: { '[0].chain_id': CHAIN_ID },
	verify__submit_202_options: { '[0].chain_id': CHAIN_ID },
	verify__submit_202_text_alias: { '[0].chain_id': CHAIN_ID },
	verify__list_200_modified_at_crosses_midnight_by_minutes: { '[0].modified_at': SAME_INSTANT },
	verify__status_completed_durable_modified_at_crosses_midnight_by_minutes: {
		'[0].modified_at': SAME_INSTANT,
	},
	verify__status_completed_live_modified_at_crosses_midnight_by_minutes: {
		'[0].modified_at': SAME_INSTANT,
	},
	verify__verification_200_modified_at_crosses_midnight_by_minutes: {
		'[0].modified_at': SAME_INSTANT,
	},
	verify__verification_200_modified_at_crosses_midnight_by_minutes__audit: {
		'[0].modified_at': SAME_INSTANT,
	},
	verify__verification_200_modified_at_set: { '[0].modified_at': SAME_INSTANT },
	verify__verification_200_modified_at_set__audit: { '[0].modified_at': SAME_INSTANT },
	verify__status_cancelled_durable: { '[0].message': PROSE },
	verify__status_failed_durable: { '[0].message': PROSE },
	verify__status_failed_durable_framing: { '[0].message': PROSE },
	verify__status_failed_live: { '[0].message': PROSE },
	verify__status_failed_live_retryable: { '[0].message': PROSE },
	verify__status_not_a_claim: { '[0].message': PROSE },
	verify__status_not_a_claim_durable: { '[0].message': PROSE },
	verify__status_task_stuck: { '[0].message': PROSE },
	verify__stored_progress_failed_crashed: { '[0].message': PROSE },
	verify__stored_progress_failed_insufficient_evidence: { '[0].message': PROSE },
};

const VERSIONS = [1, 1.1, 1.2, 1.3, 1.4];

// Operations whose recorded responses come from surviving canonical endpoints.
// Legacy operations now route internally onto canonical /check, /checks, and /review
// ahead of the Feb 1, 2027 sunset and are tested directly against canonical payloads.
const CANONICAL_RECORDED_OPS = new Set(['usage', 'webhookSecret', 'extract', 'reviewDraft', 'getReview']);

describe('every node version gives the 0.8.0 output from the 2026-10-11 shape on canonical endpoints', () => {
	const names = Object.keys(canonicalCases).filter((n) =>
		CANONICAL_RECORDED_OPS.has(canonicalCases[n].operation),
	);

	it('covers every canonical recorded case', () => {
		expect(names.length).toBeGreaterThan(100);
		for (const name of names) {
			expect(output080[name]).toBeDefined();
		}
	});

	const cases = VERSIONS.flatMap((version) => names.map((name) => [version, name] as const));

	it.each(cases)('version %s: %s', async (version, name) => {
		const expected = output080[name];
		const sent: string[] = [];
		if (expected.threw !== undefined) {
			await expect(runRecordedCase(canonicalCases[name], version, sent)).rejects.toThrow(expected.threw);
			expect(sent.filter((v) => v !== '2026-10-11')).toEqual([]);
			return;
		}
		const actual = await runRecordedCase(canonicalCases[name], version, sent);
		expect(sent.filter((v) => v !== '2026-10-11')).toEqual([]);
		const known = KNOWN[name] ?? {};
		// Exact: a listed difference that no longer differs must leave the list.
		expect(differences(actual, expected.ok).sort()).toEqual(Object.keys(known).sort());
	});
});
