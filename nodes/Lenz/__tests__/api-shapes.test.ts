// Recorded Lenz API responses (./api-shapes.fixtures.ts) run through the real
// node: every output key carries the value this node has always given it.
import { NodeApiError, sleep } from 'n8n-workflow';
import type { IDataObject, IExecuteFunctions, IHttpRequestOptions } from 'n8n-workflow';

jest.mock('n8n-workflow', () => ({
	...jest.requireActual('n8n-workflow'),
	sleep: jest.fn(async () => {}),
}));

import { Lenz } from '../Lenz.node';
import { shapes } from './api-shapes.fixtures';

void sleep;

type Responder = (options: IHttpRequestOptions) => unknown;

function apiError(statusCode: number, body: Record<string, unknown>) {
	const transport = Object.assign(new Error(`Request failed with status code ${statusCode}`), {
		statusCode,
		response: { status: statusCode, data: body },
	});
	return new NodeApiError(
		{ name: 'Lenz', type: 'lenz', typeVersion: 1, position: [0, 0] } as never,
		transport as never,
	);
}

async function run(params: Record<string, unknown>, responder: Responder, continueOnFail = false) {
	const ctx = {
		getInputData: jest.fn(() => [{ json: {} }]),
		getNodeParameter: jest.fn((name: string, _i: number, fallback?: unknown) =>
			name in params ? params[name] : fallback,
		),
		getNode: jest.fn(() => ({ name: 'Lenz', type: 'lenz', typeVersion: 1, position: [0, 0] })),
		getExecutionId: jest.fn(() => 'exec-1'),
		continueOnFail: jest.fn(() => continueOnFail),
		helpers: {
			httpRequestWithAuthentication: jest.fn(async (_cred: string, options: IHttpRequestOptions) =>
				responder(options),
			),
		},
	} as unknown as IExecuteFunctions;
	const result = await new Lenz().execute.call(ctx);
	return result[0].map((item) => item.json as IDataObject);
}

const checkStatus = (body: unknown): Responder => (options) => {
	if (options.method === 'POST' && options.url === '/check') return { check_id: 'chk_1', status: 'queued' };
	if (options.method === 'GET' && options.url === '/checks/chk_1') return body;
	throw new Error(`unexpected request: ${options.method} ${options.url}`);
};

describe('recorded API responses', () => {
	describe('a failed verification (routed onto /check)', () => {
		it('keeps failure_reason, failure_class and retryable, and says why', async () => {
			const [json] = await run(
				{ operation: 'verify', claim: 'x' },
				checkStatus({
					check_id: 'chk_1',
					verifier: 'fact',
					status: 'failed',
					failure: {
						code: 'upstream_unavailable',
						detail: 'Model providers are temporarily unavailable.',
						failure_class: 'upstream_unavailable',
						retryable: true,
					},
				}),
			);
			expect(json).toMatchObject({
				status: 'failed',
				passed: null,
				task_id: 'chk_1',
				check_id: 'chk_1',
				failure_reason: 'upstream_unavailable',
				failure_class: 'upstream_unavailable',
				retryable: true,
				not_a_claim: false,
			});
			expect(String(json.message)).toMatch(/^Verification failed: .+/);
			expect(String(json.message)).not.toContain('undefined');
		});

		it('keeps the durable failure code on a failed finding', async () => {
			const [json] = await run(
				{ operation: 'verifyStatus', taskId: 'chk_1' },
				checkStatus({
					check_id: 'chk_1',
					verifier: 'fact',
					status: 'completed',
					result: 'incomplete',
					findings: [
						{
							index: 0,
							verifier: 'fact',
							status: 'failed',
							triage: 'not_checked',
							statement: 'x',
							failure: {
								code: 'internal',
								detail: 'The check stopped unexpectedly.',
								failure_class: 'internal',
								retryable: false,
							},
						},
					],
				}),
			);
			expect(json.status).toBe('failed');
			expect(json.failure_reason).toBe('internal');
			expect(json.failure_class).toBe('internal');
		});

		it('reports nothing-to-check as failure_reason "not_a_claim" and not_a_claim true', async () => {
			const [json] = await run(
				{ operation: 'verifyStatus', taskId: 'chk_1' },
				checkStatus({
					check_id: 'chk_1',
					verifier: 'fact',
					status: 'completed',
					result: 'incomplete',
					findings: [
						{
							index: 0,
							verifier: 'fact',
							status: 'failed',
							triage: 'not_checked',
							statement: 'hello',
							failure: {
								code: 'no_checkable_claim',
								detail: 'No verifiable claim found.',
								failure_class: 'invalid_input',
								retryable: false,
							},
						},
					],
				}),
			);
			expect(json.status).toBe('failed');
			expect(json.failure_reason).toBe('not_a_claim');
			expect(json.failure_class).toBe('invalid_input');
			expect(json.not_a_claim).toBe(true);
		});
	});

	describe('a completed verification (routed onto /checks/{id})', () => {
		const completedCheck = (completedAt: string): IDataObject => ({
			check_id: 'chk_1',
			verifier: 'fact',
			status: 'completed',
			result: 'clean',
			language: 'en',
			created_at: '2026-09-01T10:00:00.000000+00:00',
			completed_at: completedAt,
			findings: [
				{
					index: 0,
					verifier: 'fact',
					status: 'completed',
					triage: 'ok',
					statement: 'The Earth is round.',
					verdict: 'Accurate',
					confidence: 'high',
					rationale: 'Satellite measurements confirm Earth is an oblate spheroid.',
					fact: {
						url: 'https://lenz.io/workbench/ab6b91fe',
						sources: [{ title: 'NASA', url: 'https://nasa.example/shape' }],
					},
				},
			],
		});

		it('leaves modified_at null when it finished on the day it was created', async () => {
			const [json] = await run(
				{ operation: 'verifyStatus', taskId: 'chk_1' },
				checkStatus(completedCheck('2026-09-01T16:00:00.000000+00:00')),
			);
			expect(json.status).toBe('completed');
			expect(json.url).toBe('https://lenz.io/workbench/ab6b91fe');
			expect(json.modified_at).toBeNull();
		});

		it('sets modified_at when it finished on a later UTC day', async () => {
			const [json] = await run(
				{ operation: 'verifyStatus', taskId: 'chk_1' },
				checkStatus(completedCheck('2026-09-02T00:03:00.000000+00:00')),
			);
			expect(json.url).toBe('https://lenz.io/workbench/ab6b91fe');
			expect(json.modified_at).toBe('2026-09-02T00:03:00.000000+00:00');
			expect(json).not.toHaveProperty('completed_at');
		});

		it('reads a stored verification the same way via GET /checks/{id}', async () => {
			const [json] = await run(
				{ operation: 'getVerification', verificationId: 'chk_1' },
				() => completedCheck('2026-09-01T16:00:00.000000+00:00'),
			);
			expect(json.status).toBe('completed');
			expect(json.verdict).toBe('Accurate');
			expect(json.url).toBe('https://lenz.io/workbench/ab6b91fe');
			expect(json).toHaveProperty('modified_at');
			expect(json).not.toHaveProperty('completed_at');
		});
	});

	describe('receipts and retired operations', () => {
		it('verify async returns check_id, task_id, and chain_id: null', async () => {
			const [json] = await run({ operation: 'verify', claim: 'x', waitForCompletion: false }, () => ({
				check_id: 'chk_1',
				status: 'queued',
			}));
			expect(json.status).toBe('queued');
			expect(json.task_id).toBe('chk_1');
			expect(json.check_id).toBe('chk_1');
			expect(json.chain_id).toBeNull();
		});

		it('batch items carry the claim under `claim_text`', async () => {
			const out = await run(
				{
					operation: 'verifyBatch',
					batchClaims: { claim: [{ text: 'The Earth is round.' }, { text: 'Water boils at 100C at sea level.' }] },
				},
				() => ({ check_id: 'chk_batch', status: 'queued' }),
			);
			expect(out.map((j) => j.claim_text)).toEqual([
				'The Earth is round.',
				'Water boils at 100C at sea level.',
			]);
			expect(out.every((j) => !('claim' in j))).toBe(true);
		});

		it('retired select returns an actionable error', async () => {
			await expect(
				run({ operation: 'select', taskId: 'task_1', selectedClaims: ['a'] }, () => ({})),
			).rejects.toThrow(/Select Claims has been retired/);
		});
	});

	describe('Assess (routed onto POST /check)', () => {
		it('keeps status "no_claim" and sets not_a_claim when nothing is checkable', async () => {
			const [json] = await run({ operation: 'assess', text: 'hi' }, () => ({
				check_id: 'chk_nc',
				verifier: 'fact',
				status: 'failed',
				findings: [],
				failure: { code: 'no_checkable_claim', detail: 'No verifiable claim.' },
			}));
			expect(json.status).toBe('no_claim');
			expect(json.not_a_claim).toBe(true);
			expect(json.candidate_claims).toEqual([]);
			expect(String(json.message).length).toBeGreaterThan(0);
		});

		it('shows a failed row as verdict "Error", confidence "low"', async () => {
			const [json] = await run({ operation: 'assess', text: 'hi' }, () => ({
				check_id: 'chk_err',
				verifier: 'fact',
				status: 'completed',
				result: 'incomplete',
				findings: [
					{
						index: 0,
						verifier: 'fact',
						status: 'failed',
						triage: 'not_checked',
						statement: 'hi',
						failure: { code: 'no_checkable_claim', hint: 'Send a factual statement.' },
					},
					{
						index: 1,
						verifier: 'fact',
						status: 'failed',
						triage: 'not_checked',
						statement: 'hello',
						failure: { code: 'no_checkable_claim', hint: 'Send a factual statement.' },
					},
				],
			}));
			expect(json.status).toBe('ok');
			expect(json.not_a_claim).toBe(true);
			const rows = json.claims as IDataObject[];
			expect(rows.map((r) => [r.claim, r.verdict, r.confidence, r.passed])).toEqual([
				['hi', 'Error', 'low', false],
				['hello', 'Error', 'low', false],
			]);
			expect(rows.map((r) => [r.error_code, r.identified_claims, typeof r.hint])).toEqual([
				['no_claim', [], 'string'],
				['no_claim', [], 'string'],
			]);
		});

		it('maps a mixed wave row by row', async () => {
			const [json] = await run({ operation: 'assess', text: 'many' }, () => ({
				check_id: 'chk_mix',
				verifier: 'fact',
				status: 'completed',
				result: 'incomplete',
				findings: [
					{
						index: 0,
						verifier: 'fact',
						status: 'completed',
						triage: 'ok',
						statement: 'Fact A.',
						verdict: 'Accurate',
						confidence: 'high',
					},
					{
						index: 1,
						verifier: 'fact',
						status: 'failed',
						triage: 'not_checked',
						statement: 'Hi',
						failure: { code: 'no_checkable_claim', hint: 'Not checkable.' },
					},
					{
						index: 2,
						verifier: 'fact',
						status: 'failed',
						triage: 'not_checked',
						statement: 'B',
						failure: { code: 'upstream_unavailable', hint: 'Retry later.' },
					},
					{
						index: 3,
						verifier: 'fact',
						status: 'failed',
						triage: 'not_checked',
						statement: 'C',
						failure: { code: 'internal', hint: 'Retry later.' },
					},
				],
			}));
			expect(json.not_a_claim).toBe(false);
			const rows = json.claims as IDataObject[];
			expect(rows.map((r) => r.verdict)).toEqual(['Accurate', 'Error', 'Error', 'Error']);
			expect(rows.map((r) => r.passed)).toEqual([true, false, false, false]);
			expect(rows.map((r) => r.error_code)).toEqual([null, 'no_claim', 'upstream_unavailable', 'internal']);
			expect(rows.map((r) => r.identified_claims)).toEqual([[], [], [], []]);
			expect(rows[0].hint).toBeNull();
			expect(rows.slice(1).every((r) => typeof r.hint === 'string' && r.hint.length > 0)).toBe(true);
		});

		it('maps a single checked claim', async () => {
			const [json] = await run({ operation: 'assess', text: 'x' }, () => ({
				check_id: 'chk_one',
				verifier: 'fact',
				status: 'completed',
				result: 'clean',
				findings: [
					{
						index: 0,
						verifier: 'fact',
						status: 'completed',
						triage: 'ok',
						statement: 'The registry reported 4,200 filings in 2024.',
						verdict: 'Accurate',
						confidence: 'high',
					},
				],
			}));
			expect(json.not_a_claim).toBe(false);
			expect((json.claims as IDataObject[])[0]).toMatchObject({
				claim: 'The registry reported 4,200 filings in 2024.',
				verdict: 'Accurate',
				confidence: 'high',
				passed: true,
				error_code: null,
				identified_claims: [],
				hint: null,
			});
		});
	});

	describe('Extract', () => {
		const extractBody = (status: string, statements: IDataObject[]): IDataObject => ({
			status,
			statements,
			original_input: 'x',
		});

		it('flags an input with nothing to check', async () => {
			const [json] = await run({ operation: 'extract', text: 'x' }, () =>
				extractBody('no_checkable_claim', []),
			);
			// The node's own word.
			expect(json.status).toBe('not_a_claim');
			expect(json.not_a_claim).toBe(true);
		});

		it('does not flag an input with claims', async () => {
			const [json] = await run({ operation: 'extract', text: 'x' }, () =>
				extractBody('ready', [{ statement: 'The Earth is round.' }]),
			);
			expect(json.not_a_claim).toBe(false);
		});
	});

	describe('refusals on the error output', () => {
		const refuse = (statusCode: number, body: unknown, params: Record<string, unknown>) =>
			run(params, () => {
				throw apiError(statusCode, body as Record<string, unknown>);
			}, true);

		it('a 429 states its wait', async () => {
			const [json] = await refuse(429, shapes.extractRateLimited, {
				operation: 'extract',
				text: 'Some text',
			});
			expect(json.status_code).toBe(429);
			expect(json.code).toBe('extract_daily_limit');
			expect(json.resets_in_seconds).toBe(900);
			expect(json.limit).toBe(1000);
		});

		it('a 503 states retry_after', async () => {
			const [json] = await refuse(503, shapes.capacity503, { operation: 'assess', text: 'x' });
			expect(json.code).toBe('capacity');
			expect(json.retry_after).toBe(60);
			expect(String(json.error_message)).toContain('~60s');
		});

		it('an in-flight 429 states its wait', async () => {
			// The node waits for a slot on the real clock; jump it past the budget.
			let now = Date.now();
			const spy = jest.spyOn(Date, 'now').mockImplementation(() => (now += 120000));
			try {
				const [json] = await refuse(429, shapes.reviewInFlight429, {
					operation: 'reviewDraft',
					draft: 'A draft.',
					waitForCompletion: false,
				});
				expect(json.code).toBe('review_in_flight');
				expect(json.retry_after).toBe(60);
			} finally {
				spy.mockRestore();
			}
		});

		it('a 402 carries cost and credits_remaining', async () => {
			const [json] = await refuse(402, shapes.noCredits402, { operation: 'verify', claim: 'x' });
			expect(json.code).toBe('no_credits');
			expect(json.cost).toBe(10);
			expect(json.credits_remaining).toBe(0);
			expect(String(json.error_message)).toContain('No remaining');
		});
	});

	describe('Review', () => {
		it('hands on the review body and adds passed', async () => {
			const [json] = await run({ operation: 'getReview', reviewId: 'rev_1' }, () => shapes.reviewCompletedClean);
			expect(json.status).toBe('completed');
			expect(json.outcome).toBe('clean');
			expect(json.passed).toBe(true);
			expect(json.review_id).toEqual(expect.any(String));
		});
	});
});
