// Imported, not read off disk: the community-node lint bans `node:fs`,
// `node:path` and `__dirname` in this package, tests included.
import packageJson from '../../../package.json';
import { NodeApiError, NodeOperationError, sleep } from 'n8n-workflow';
import type {
	IDataObject,
	IExecuteFunctions,
	IHttpRequestOptions,
	INodePropertyCollection,
	INodePropertyOptions,
} from 'n8n-workflow';

// sleep is used for verify polling backoff; make it instant in tests.
jest.mock('n8n-workflow', () => ({
	...jest.requireActual('n8n-workflow'),
	sleep: jest.fn(async () => {}),
}));

import {
	API_VERSION,
	Lenz,
	POLL_TIMEOUT_MS,
	fillExtractOutputKeys,
	fillReviewOutputKeys,
	isPassingVerdict,
	normalizeUploadFile,
} from '../Lenz.node';
import type { Finding, UncheckedItem } from '../Lenz.node';

// A responder receives the httpRequest options and returns the mocked response
// body (or throws to simulate an API/transport error).
type Responder = (options: IHttpRequestOptions) => unknown;

/**
 * A failure in the shape the node actually receives at runtime.
 *
 * `httpRequestWithAuthentication` never rethrows the transport error — it
 * catches it and throws `new NodeApiError(node, error)`. That matters twice
 * over, and a hand-rolled `Object.assign(new Error(), { statusCode, body })`
 * fixture gets both wrong:
 *
 *  1. the parsed body is no longer at `.body`; NodeApiError lifts it onto
 *     `context.data`, so any handler reading `.body` finds nothing; and
 *  2. NodeApiError's constructor starts with `if (errorResponse instanceof
 *     NodeApiError) return errorResponse`, so re-wrapping the caught error to
 *     attach a custom message silently discards that message.
 *
 * Both bugs are invisible to a plain-Error fixture and both are live in
 * production, so every error test goes through this.
 */
function apiError(statusCode: number, body?: Record<string, unknown>, message?: string) {
	const transport = Object.assign(
		new Error(message ?? `Request failed with status code ${statusCode}`),
		{
			statusCode,
			response: { status: statusCode, ...(body === undefined ? {} : { data: body }) },
		},
	);
	return new NodeApiError(
		{ name: 'Lenz', type: 'lenz', typeVersion: 1, position: [0, 0] } as never,
		transport as never,
	);
}

function createContext(
	params: Record<string, unknown>,
	responder: Responder,
	continueOnFail = false,
	itemCount = 1,
	// The node's identity is a test input for the Idempotency-Key: its name is
	// user-editable free text, and its id is absent on older n8n versions.
	nodeIdentity: { name?: string; id?: string; typeVersion?: number } = {},
	binaryDataByItem?: Array<Record<string, { buffer: Buffer; fileName?: string; mimeType?: string }>>,
): { ctx: IExecuteFunctions; httpMock: jest.Mock; calls: IHttpRequestOptions[] } {
	const typeVersion = nodeIdentity.typeVersion ?? 1;
	const items = Array.from({ length: itemCount }, () => ({ json: {} }));
	const calls: IHttpRequestOptions[] = [];
	const httpMock = jest.fn(async (_credType: string, options: IHttpRequestOptions) => {
		calls.push(options);
		return responder(options);
	});
	const assertBinaryDataMock = jest.fn((itemIndex: number, propertyName: string) => {
		const itemBinary = binaryDataByItem?.[itemIndex] ?? {};
		const entry = itemBinary[propertyName];
		if (!entry) {
			throw new Error(`No binary data on item ${itemIndex} property "${propertyName}"`);
		}
		return {
			data: entry.buffer.toString('base64'),
			mimeType: entry.mimeType ?? 'application/octet-stream',
			fileName: entry.fileName,
		};
	});
	const getBinaryDataBufferMock = jest.fn(async (itemIndex: number, propertyName: string) => {
		const itemBinary = binaryDataByItem?.[itemIndex] ?? {};
		const entry = itemBinary[propertyName];
		if (!entry) {
			throw new Error(`No binary data on item ${itemIndex} property "${propertyName}"`);
		}
		return entry.buffer;
	});
	const prepareBinaryDataMock = jest.fn(async (buffer: Buffer, fileName?: string, mimeType?: string) => {
		return {
			data: buffer.toString('base64'),
			fileName,
			mimeType,
		};
	});
	const ctx = {
		getInputData: jest.fn(() => items),
		getNodeParameter: jest.fn((name: string, _itemIndex: number, fallback?: unknown) => {
			if (name in params) return params[name];
			// What real n8n does for a parameter the workflow never saved: the
			// default of the copy shown at the node's version. Modelled for
			// `authentication` only, the one parameter whose default differs by
			// version; everything else keeps the caller's fallback.
			if (name === 'authentication') {
				const copy = new Lenz().description.properties.find(
					(p) =>
						p.name === name &&
						((p.displayOptions?.show?.['@version'] as unknown[] | undefined) ?? [typeVersion]).includes(
							typeVersion,
						),
				);
				if (copy) return copy.default;
			}
			return fallback;
		}),
		getNode: jest.fn(() => ({
			name: nodeIdentity.name ?? 'Lenz',
			...(nodeIdentity.id === undefined ? {} : { id: nodeIdentity.id }),
			type: 'lenz',
			typeVersion,
			position: [0, 0],
		})),
		getExecutionId: jest.fn(() => 'exec-1'),
		continueOnFail: jest.fn(() => continueOnFail),
		helpers: {
			httpRequestWithAuthentication: httpMock,
			assertBinaryData: assertBinaryDataMock,
			getBinaryDataBuffer: getBinaryDataBufferMock,
			prepareBinaryData: prepareBinaryDataMock,
		},
	} as unknown as IExecuteFunctions;
	return { ctx, httpMock, calls };
}

async function runNode(
	params: Record<string, unknown>,
	responder: Responder,
	continueOnFail = false,
	itemCount = 1,
	nodeIdentity: { name?: string; id?: string; typeVersion?: number } = {},
	binaryDataByItem?: Array<Record<string, { buffer: Buffer; fileName?: string; mimeType?: string }>>,
) {
	const { ctx, httpMock, calls } = createContext(
		params,
		responder,
		continueOnFail,
		itemCount,
		nodeIdentity,
		binaryDataByItem,
	);
	const node = new Lenz();
	const result = await node.execute.call(ctx);
	return { output: result[0], httpMock, calls };
}

// Convenience responder that never expects to be called (empty-input paths).
const noCall: Responder = (options) => {
	throw new Error(`unexpected request: ${options.method} ${options.url}`);
};

describe('Lenz node - Assess (Fast)', () => {
	const checkCompleted = (findings: IDataObject[], extra: IDataObject = {}): IDataObject => ({
		check_id: 'chk_assess_1',
		verifier: 'fact',
		status: 'completed',
		result: 'clean',
		language: 'en',
		findings,
		...extra,
	});

	it('derives passed=true for Accurate/True verdicts and passed=false for Inaccurate/False verdicts via POST /check', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('POST');
			expect(options.url).toBe('/check');
			expect(options.body).toEqual({ verifier: 'fact', items: [{ statement: 'some text' }] });
			return checkCompleted([
				{ index: 0, verifier: 'fact', status: 'completed', statement: 'A', verdict: 'Accurate', confidence: 'high' },
				{ index: 1, verifier: 'fact', status: 'completed', statement: 'B', verdict: 'Inaccurate', confidence: 'high' },
				{ index: 2, verifier: 'fact', status: 'completed', statement: 'C', verdict: 'Mostly accurate', confidence: 'medium' },
				{ index: 3, verifier: 'fact', status: 'completed', statement: 'D', verdict: 'Mostly inaccurate', confidence: 'medium' },
				{ index: 4, verifier: 'fact', status: 'completed', statement: 'E', verdict: 'Mixed', confidence: 'low' },
			]);
		};

		const { output } = await runNode({ operation: 'assess', text: 'some text' }, responder);

		expect(output[0].json.status).toBe('ok');
		const claims = (output[0].json as IDataObject).claims as IDataObject[];
		expect(claims[0].passed).toBe(true);
		expect(claims[1].passed).toBe(false);
		expect(claims[2].passed).toBe(true);
		expect(claims[3].passed).toBe(false);
		expect(claims[4].passed).toBe(false);
	});

	it('echoes the check language the API returned', async () => {
		const responder: Responder = () =>
			checkCompleted(
				[{ index: 0, verifier: 'fact', status: 'completed', statement: 'A', verdict: 'Accurate', confidence: 'high' }],
				{ language: 'es' },
			);
		const { output } = await runNode({ operation: 'assess', text: 'texto' }, responder);
		const claims = (output[0].json as IDataObject).claims as IDataObject[];
		expect(claims[0].language).toBe('es');
	});

	it('passes on the finding rationale, null when a row has none, and never a dissent', async () => {
		const responder: Responder = () =>
			checkCompleted([
				{ index: 0, verifier: 'fact', status: 'completed', statement: 'A', verdict: 'Accurate', confidence: 'high', rationale: 'Agrees.' },
				{ index: 1, verifier: 'fact', status: 'completed', statement: 'B', verdict: 'Inaccurate', confidence: 'high', rationale: 'Refuted.' },
				{ index: 2, verifier: 'fact', status: 'completed', statement: 'C', verdict: 'Mixed', confidence: 'low' },
				{ index: 3, verifier: 'fact', status: 'failed', statement: 'D', verdict: null, confidence: null, rationale: null },
			]);
		const { output } = await runNode({ operation: 'assess', text: 'some text' }, responder);
		const claims = (output[0].json as IDataObject).claims as IDataObject[];
		expect(claims[0].rationale).toBe('Agrees.');
		expect(claims[1].rationale).toBe('Refuted.');
		expect(claims[2].rationale).toBeNull();
		expect(claims[3].rationale).toBeNull();
		for (const row of claims) expect('dissent' in row).toBe(false);
	});

	it('passes through error_code, identified_claims, and hint on Assess rows', async () => {
		const responder: Responder = () =>
			checkCompleted([
				{
					index: 0,
					verifier: 'fact',
					statement: 'Primary claim.',
					status: 'completed',
					verdict: 'Accurate',
					confidence: 'high',
					failure: null,
				},
				{
					index: 1,
					verifier: 'fact',
					statement: 'hello',
					status: 'failed',
					verdict: null,
					confidence: null,
					failure: {
						code: 'no_checkable_claim',
						detail: 'No claim in the input could be checked against public evidence.',
						hint: 'Send one factual claim.',
						failure_class: 'invalid_input',
						retryable: false,
					},
				},
				{
					index: 2,
					verifier: 'fact',
					statement: 'vendor down',
					status: 'failed',
					verdict: null,
					confidence: null,
					failure: {
						code: 'future_cause',
						hint: 123,
					},
				},
			]);
		const { output } = await runNode({ operation: 'assess', text: 'some text' }, responder);
		const claims = (output[0].json as IDataObject).claims as IDataObject[];
		expect(claims[0]).toMatchObject({
			verdict: 'True',
			error_code: null,
			identified_claims: [],
			hint: null,
		});
		expect(claims[1]).toMatchObject({
			verdict: 'Error',
			confidence: 'low',
			error_code: 'no_claim',
			identified_claims: [],
			hint: 'Send one factual claim.',
		});
		expect(claims[2]).toMatchObject({
			verdict: 'Error',
			confidence: 'low',
			error_code: 'future_cause',
			identified_claims: [],
			hint: null,
		});
		for (const row of claims) expect('candidate_claims' in row).toBe(false);
	});

	describe('Suggest Rewrite', () => {
		const rows = checkCompleted([
			{
				index: 0,
				verifier: 'fact',
				status: 'completed',
				statement: 'The Eiffel Tower is in Berlin.',
				verdict: 'Inaccurate',
				confidence: 'high',
				suggestion: { rewrite: 'The Eiffel Tower is in Paris.' },
			},
			{
				index: 1,
				verifier: 'fact',
				status: 'completed',
				statement: 'Water boils at 100 C at sea level.',
				verdict: 'Accurate',
				confidence: 'high',
				suggestion: { rewrite: null },
			},
			{ index: 2, verifier: 'fact', status: 'completed', statement: 'C', verdict: 'Mixed', confidence: 'low' },
		]);

		it('sends nothing new and adds no key while it is off', async () => {
			const { calls, output } = await runNode({ operation: 'assess', text: 'some text' }, () => rows);
			expect(calls[0].body).toEqual({ verifier: 'fact', items: [{ statement: 'some text' }] });
			const claims = (output[0].json as IDataObject).claims as IDataObject[];
			for (const row of claims) expect('suggested_rewrite' in row).toBe(false);
		});

		it('asks for suggest_edits and passes each row\'s rewrite on, null where there is none', async () => {
			const { calls, output } = await runNode(
				{ operation: 'assess', text: 'some text', suggestRewrite: true },
				() => rows,
			);
			expect(calls[0].body).toEqual({
				verifier: 'fact',
				items: [{ statement: 'some text' }],
				suggest_edits: true,
			});
			const claims = (output[0].json as IDataObject).claims as IDataObject[];
			expect(claims.map((c) => c.suggested_rewrite)).toEqual(['The Eiffel Tower is in Paris.', null, null]);
		});
	});

	describe('searched_pages', () => {
		const rowsOf = async (searched: unknown, extra: IDataObject = {}) => {
			const { output } = await runNode({ operation: 'assess', text: 'some text' }, () =>
				checkCompleted([
					{
						index: 0,
						verifier: 'fact',
						status: 'completed',
						statement: 'A',
						verdict: 'Accurate',
						confidence: 'high',
						fact: { sources: searched },
						...extra,
					},
				]),
			);
			return ((output[0].json as IDataObject).claims as IDataObject[])[0];
		};

		it('passes on the pages the reviewers looked at, title and url only, in the order sent', async () => {
			const row = await rowsOf([
				{ title: 'First page', url: 'https://example.org/a', extra: 'dropped' },
				{ title: 'Second page', url: 'http://example.com/b?q=1#frag' },
			]);
			expect(row.searched_pages).toEqual([
				{ title: 'First page', url: 'https://example.org/a' },
				{ title: 'Second page', url: 'http://example.com/b?q=1#frag' },
			]);
		});

		it('is an empty list when the row has none, or an older API sends no key', async () => {
			expect((await rowsOf([])).searched_pages).toEqual([]);
			expect((await rowsOf(undefined)).searched_pages).toEqual([]);
			expect((await rowsOf(null)).searched_pages).toEqual([]);
		});

		it('is an empty list when the value is not a list', async () => {
			for (const bad of ['https://example.org', { title: 'T', url: 'https://example.org' }, 7, true]) {
				expect((await rowsOf(bad)).searched_pages).toEqual([]);
			}
		});

		it('keeps an entry only with a non-empty string title and an http(s) url with a host and no credentials', async () => {
			const row = await rowsOf([
				{ title: 'Kept', url: 'HTTPS://Example.org/x' },
				{ title: '', url: 'https://example.org/empty-title' },
				{ title: '   ', url: 'https://example.org/blank-title' },
				{ title: 42, url: 'https://example.org/number-title' },
				{ url: 'https://example.org/no-title' },
				{ title: 'No url' },
				{ title: 'Number url', url: 7 },
				{ title: 'Script', url: 'javascript:alert(1)' },
				{ title: 'Data', url: 'data:text/html,<b>x</b>' },
				{ title: 'File', url: 'file:///etc/passwd' },
				{ title: 'Ftp', url: 'ftp://example.org/x' },
				{ title: 'Relative', url: '/path/only' },
				{ title: 'Scheme only', url: 'https://' },
				{ title: 'No host', url: 'https:///path' },
				{ title: 'Credentials', url: 'https://user:pass@example.org/x' },
				{ title: 'User only', url: 'https://user@example.org/x' },
				'https://example.org/a-string',
				null,
				7,
				['https://example.org'],
			]);
			expect(row.searched_pages).toEqual([{ title: 'Kept', url: 'HTTPS://Example.org/x' }]);
		});

		it('turns control characters in a title into spaces and caps it at 200 characters', async () => {
			const row = await rowsOf([
				{ title: 'Line one\nline two\ttabbed\u0000nul\u001b[0m', url: 'https://example.org/a' },
				{ title: 'x'.repeat(250), url: 'https://example.org/b' },
			]);
			const pages = row.searched_pages as IDataObject[];
			expect(pages[0].title).toBe('Line one line two tabbed nul [0m');
			expect((pages[1].title as string).length).toBe(200);
		});

		it('drops an entry whose url holds a space, newline, tab or other control character', async () => {
			const row = await rowsOf([
				{ title: 'Space', url: 'https://example.org/a b' },
				{ title: 'Newline', url: 'https://example.org/a\nb' },
				{ title: 'Tab', url: 'https://example.org/a\tb' },
				{ title: 'Nul', url: 'https://example.org/a\u0000b' },
				{ title: 'Trailing', url: 'https://example.org/a ' },
				{ title: 'Line separator', url: 'https://example.org/a b' },
				{ title: 'Kept', url: 'https://example.org/ab' },
			]);
			expect(row.searched_pages).toEqual([{ title: 'Kept', url: 'https://example.org/ab' }]);
		});

		it('drops an entry whose title is only whitespace or control characters, and collapses runs inside one', async () => {
			const row = await rowsOf([
				{ title: ' \n\t\u0000\u001b ', url: 'https://example.org/a' },
				{ title: 'One \n\n two\t\tthree', url: 'https://example.org/b' },
				{ title: `${'x'.repeat(199)} y`, url: 'https://example.org/c' },
			]);
			expect(row.searched_pages).toEqual([
				{ title: 'One two three', url: 'https://example.org/b' },
				{ title: 'x'.repeat(199), url: 'https://example.org/c' },
			]);
		});

		it('leaves markup in a title as text and does not touch it', async () => {
			const row = await rowsOf([{ title: '<img src=x onerror=alert(1)>', url: 'https://example.org/a' }]);
			expect(row.searched_pages).toEqual([
				{ title: '<img src=x onerror=alert(1)>', url: 'https://example.org/a' },
			]);
		});

		it('is an empty list on an Error row', async () => {
			const { output } = await runNode({ operation: 'assess', text: 'some text' }, () =>
				checkCompleted([
					{ index: 0, verifier: 'fact', statement: 'A', status: 'failed', verdict: null, confidence: null, fact: { sources: [] } },
				]),
			);
			const row = ((output[0].json as IDataObject).claims as IDataObject[])[0];
			expect(row.searched_pages).toEqual([]);
		});
	});

	it('skips empty text input instead of failing the batch', async () => {
		const { output, httpMock } = await runNode({ operation: 'assess', text: '   ' }, noCall);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('returns status "no_claim" when no verifiable claim is found', async () => {
		const responder: Responder = () => ({
			check_id: 'chk_nc',
			verifier: 'fact',
			status: 'failed',
			findings: [],
			failure: { code: 'no_checkable_claim', detail: 'No claim found' },
		});
		const { output } = await runNode({ operation: 'assess', text: 'just chatting' }, responder);
		expect(output[0].json).toEqual({
			status: 'no_claim',
			message: 'No verifiable claim detected',
			candidate_claims: [],
			not_a_claim: true,
		});
	});

	it('distinguishes operational failures and cancellations from no_claim on Assess', async () => {
		const failedRun = await runNode({ operation: 'assess', text: 'vague text' }, () => ({
			check_id: 'chk_fail',
			verifier: 'fact',
			status: 'failed',
			findings: [],
			failure: { code: 'upstream_unavailable', detail: 'Providers down', failure_class: 'upstream_unavailable', retryable: true },
		}));
		expect(failedRun.output[0].json).toMatchObject({
			status: 'failed',
			check_id: 'chk_fail',
			failure_reason: 'upstream_unavailable',
			failure_class: 'upstream_unavailable',
			retryable: true,
			not_a_claim: false,
		});

		const cancelledRun = await runNode({ operation: 'assess', text: 'vague text' }, () => ({
			check_id: 'chk_cancel',
			verifier: 'fact',
			status: 'cancelled',
			findings: [],
		}));
		expect(cancelledRun.output[0].json).toMatchObject({
			status: 'cancelled',
			check_id: 'chk_cancel',
			failure_reason: 'cancelled',
			failure_class: 'cancelled',
			retryable: false,
			not_a_claim: false,
		});
	});

	it('records synchronously completed Assess check_ids so a later item failure still names them', async () => {
		let posts = 0;
		const ctx = createContext(
			{ operation: 'assess', text: 'Paris is in France.' },
			() => {
				posts += 1;
				if (posts === 1) {
					return checkCompleted([
						{ index: 0, verifier: 'fact', status: 'completed', statement: 'Paris is in France.', verdict: 'Accurate', confidence: 'high' },
					]);
				}
				throw apiError(402, { code: 'no_credits', detail: 'No remaining credits.' });
			},
			false,
			2,
		);
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as { description?: string }).description ?? '').toMatch(/check_id chk_assess_1/);
	});
});

describe('Lenz node - what an expression hands a text field', () => {
	const ID_OPERATIONS: Array<[string, Record<string, unknown>]> = [
		['verifyStatus', { taskId: undefined }],
		['getVerification', { verificationId: undefined }],
		['deleteVerification', { verificationId: undefined }],
		['getReview', { reviewId: undefined }],
		['getCitationCheck', { citecheckId: undefined }],
		['deleteCheck', { checkId: undefined }],
		['getCertificate', { certificateId: undefined }],
	];

	it.each(ID_OPERATIONS)('%s skips an input that is missing, without a request', async (operation, params) => {
		for (const missing of [undefined, null, '', '   ']) {
			const filled = Object.fromEntries(
				Object.entries(params).map(([key, value]) => [key, value === undefined ? missing : value]),
			);
			const { output, httpMock } = await runNode({ operation, ...filled }, noCall);
			expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
			expect(httpMock).not.toHaveBeenCalled();
		}
	});

	it.each([
		['verify', 'claim'],
		['assess', 'text'],
		['extract', 'text'],
		['reviewDraft', 'draft'],
	])('%s skips a missing %s, without a request', async (operation, field) => {
		for (const missing of [undefined, null]) {
			const { output, httpMock } = await runNode({ operation, [field]: missing }, noCall);
			expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
			expect(httpMock).not.toHaveBeenCalled();
		}
	});

	it('sends a number as its text', async () => {
		const { calls } = await runNode({ operation: 'assess', text: 42 }, () => ({
			check_id: 'chk_42',
			verifier: 'fact',
			status: 'completed',
			findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: '42', verdict: 'Accurate', confidence: 'high' }],
		}));
		expect(calls[0].body).toMatchObject({ verifier: 'fact', items: [{ statement: '42' }] });
	});

	it('reads a citation pair the same way on POST /check', async () => {
		const pairs = await runNode(
			{
				operation: 'checkCitations',
				citationInput: 'pairs',
				waitForCompletion: false,
				citationPairs: {
					pair: [
						{ statement: 42, cite: ' 42 U.S.C. § 1983 ', url: null, doi: undefined },
						{ statement: 'Water boils at 100 °C.', url: 'https://example.com', cite: null },
					],
				},
			},
			() => ({ check_id: 'chk_cc1', status: 'queued' }),
		);
		expect(pairs.calls[0].url).toBe('/check');
		expect(pairs.calls[0].body).toMatchObject({
			verifier: 'citation',
			items: [
				{ statement: '42', cite: '42 U.S.C. § 1983' },
				{ statement: 'Water boils at 100 °C.', url: 'https://example.com' },
			],
		});
	});

	it('refuses an object with a message naming the field', async () => {
		await expect(runNode({ operation: 'assess', text: { a: 1 } }, noCall)).rejects.toThrow(
			/"text" must be text or a number, but the expression returned an object/,
		);
	});

	it.each([
		['getVerification', { verificationId: 'a/b?c' }, '/checks/a%2Fb%3Fc'],
		['deleteVerification', { verificationId: 'a/b' }, '/checks/a%2Fb'],
		['verifyStatus', { taskId: 'a/b' }, '/checks/a%2Fb'],
		['deleteCheck', { checkId: 'a/b' }, '/checks/a%2Fb'],
		['getCertificate', { certificateId: 'a/b' }, '/certificates/a%2Fb'],
	])('%s encodes the ID into the canonical path', async (operation, params, path) => {
		const { calls } = await runNode({ operation, ...params }, () => ({ status: 'running' }), true);
		expect(calls[0].url).toBe(path);
	});
});

describe('Lenz node - Verify (Deep) routed onto POST /check', () => {
	function verifyResponder(terminalStatus: IDataObject): Responder {
		return (options) => {
			if (options.method === 'POST' && options.url === '/check') {
				return { check_id: 'chk_1', status: 'queued' };
			}
			if (options.method === 'GET' && options.url === '/checks/chk_1') {
				return terminalStatus;
			}
			throw new Error(`unexpected request: ${options.method} ${options.url}`);
		};
	}

	const completedStatus: IDataObject = {
		check_id: 'chk_1',
		verifier: 'fact',
		status: 'completed',
		result: 'issues_found',
		warnings: [{ code: 'stale', message: 'stale source' }],
		language: 'en',
		created_at: '2026-08-01T00:00:00Z',
		completed_at: '2026-08-01T00:01:00Z',
		findings: [
			{
				index: 0,
				verifier: 'fact',
				status: 'completed',
				triage: 'fix',
				statement: 'Some claim',
				verdict: 'Inaccurate',
				confidence: 'high',
				rationale: 'The figure is off by an order of magnitude.',
				suggestion: { rewrite: 'The figure is closer to 4 million.' },
				fact: {
					url: 'https://lenz.io/workbench/ver_123',
					sources: [
						{
							title: 'Source A',
							url: 'https://a.example',
							snippet: 'quote A',
							source_name: 'A News',
							date: '2026-01-01',
						},
						{ title: 'No URL source', url: '' },
						{ title: 'Source B', url: 'https://b.example' },
					],
				},
			},
		],
	};

	it('returns the full branch-ready object on a completed verification', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			verifyResponder(completedStatus),
		);
		const json = output[0].json as IDataObject;

		expect(json.status).toBe('completed');
		expect(json.passed).toBe(false);
		expect(json.verdict).toBe('False');
		expect(json.lenz_score).toBeNull();
		expect(json.verification_id).toBe('chk_1');
		expect(json.check_id).toBe('chk_1');
		expect(json.url).toBe('https://lenz.io/workbench/ver_123');
		expect(json.citations).toEqual([
			{
				title: 'Source A',
				url: 'https://a.example',
				source_name: 'A News',
				snippet: 'quote A',
				date: '2026-01-01',
			},
			{ title: 'Source B', url: 'https://b.example', source_name: '', snippet: '', date: '' },
		]);
	});

	it('handles synchronous 200 completion directly from POST /check without polling', async () => {
		const { calls, output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			() => completedStatus,
		);
		expect(calls).toHaveLength(1);
		expect(calls[0].url).toBe('/check');
		expect(output[0].json.status).toBe('completed');
		expect(output[0].json.verdict).toBe('False');
	});

	it('preserves source origin when present in citations', async () => {
		const statusWithOrigin: IDataObject = {
			check_id: 'chk_1',
			verifier: 'fact',
			status: 'completed',
			result: 'clean',
			findings: [
				{
					index: 0,
					verifier: 'fact',
					status: 'completed',
					triage: 'ok',
					statement: 'Some claim',
					verdict: 'Accurate',
					confidence: 'high',
					rationale: 'Confirmed.',
					fact: {
						sources: [
							{ title: 'Supplied Doc', url: 'https://supplied.example', origin: 'supplied' },
							{ title: 'Web Source', url: 'https://web.example', origin: 'web' },
							{ title: 'Legacy Source', url: 'https://legacy.example' },
						],
					},
				},
			],
		};
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			verifyResponder(statusWithOrigin),
		);
		const json = output[0].json as IDataObject;
		expect(json.citations).toEqual([
			{
				title: 'Supplied Doc',
				url: 'https://supplied.example',
				source_name: '',
				snippet: '',
				date: '',
				origin: 'supplied',
			},
			{
				title: 'Web Source',
				url: 'https://web.example',
				source_name: '',
				snippet: '',
				date: '',
				origin: 'web',
			},
			{
				title: 'Legacy Source',
				url: 'https://legacy.example',
				source_name: '',
				snippet: '',
				date: '',
			},
		]);
	});

	it('submits supplied_sources from additionalFields with non-empty fields alongside items', async () => {
		let submitBody: IDataObject | undefined;
		await runNode(
			{
				operation: 'verify',
				claim: 'Some claim',
				additionalFields: {
					supplied_sources: {
						sources: [
							{
								text: 'Excerpts from report',
								title: 'Annual Report',
								url: 'https://report.example',
								doi: '',
								cite: '',
								published_date: '2026-01-15',
							},
							{
								text: 'Academic paper extract',
								doi: '10.1038/s41586-026-0001-x',
							},
						],
					},
				},
			},
			(options) => {
				if (options.method === 'POST' && options.url === '/check') {
					submitBody = options.body as IDataObject;
					return { check_id: 'chk_1', status: 'queued' };
				}
				return completedStatus;
			},
		);
		expect(submitBody?.supplied_sources).toEqual([
			{
				text: 'Excerpts from report',
				title: 'Annual Report',
				url: 'https://report.example',
				published_date: '2026-01-15',
			},
			{
				text: 'Academic paper extract',
				doi: '10.1038/s41586-026-0001-x',
			},
		]);
	});

	it('ignores supplied_sources with empty or whitespace-only text', async () => {
		let submitBody: IDataObject | undefined;
		await runNode(
			{
				operation: 'verify',
				claim: 'Some claim',
				additionalFields: {
					supplied_sources: {
						sources: [{ text: '   ', url: 'https://empty.example' }],
					},
				},
			},
			(options) => {
				if (options.method === 'POST' && options.url === '/check') {
					submitBody = options.body as IDataObject;
					return { check_id: 'chk_1', status: 'queued' };
				}
				return completedStatus;
			},
		);
		expect(submitBody?.supplied_sources).toBeUndefined();
	});

	it('surfaces key_finding, warnings, url, and language from canonical finding', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			verifyResponder(completedStatus),
		);
		const json = output[0].json as IDataObject;
		expect(json.key_finding).toBe('The figure is off by an order of magnitude.');
		expect(json.executive_summary).toBe('The figure is off by an order of magnitude.');
		expect(json.domain).toBeUndefined();
		expect(json.entities).toBeUndefined();
		expect(json.warnings).toEqual([{ code: 'stale', message: 'stale source' }]);
		expect(json.url).toBe('https://lenz.io/workbench/ver_123');
		expect(json.language).toBe('en');
	});

	it('maps url on completed verifications (and null when absent)', async () => {
		const withUrl = verifyResponder({
			check_id: 'chk_1',
			status: 'completed',
			findings: [
				{
					index: 0,
					verifier: 'fact',
					status: 'completed',
					verdict: 'Accurate',
					confidence: 'high',
					fact: { url: 'https://lenz.io/workbench/ver_url', sources: [] },
				},
			],
		});
		const { output: out1 } = await runNode({ operation: 'verify', claim: 'Claim' }, withUrl);
		expect((out1[0].json as IDataObject).url).toBe('https://lenz.io/workbench/ver_url');

		const withoutUrl = verifyResponder({
			check_id: 'chk_1',
			status: 'completed',
			findings: [
				{
					index: 0,
					verifier: 'fact',
					status: 'completed',
					verdict: 'Accurate',
					confidence: 'high',
					fact: { sources: [] },
				},
			],
		});
		const { output: out2 } = await runNode({ operation: 'verify', claim: 'Claim' }, withoutUrl);
		expect((out2[0].json as IDataObject).url).toBeNull();
	});

	it('defaults key_finding to "" when rationale is absent', async () => {
		const responder = verifyResponder({
			check_id: 'chk_1',
			status: 'completed',
			findings: [
				{ index: 0, verifier: 'fact', status: 'completed', verdict: 'Accurate', confidence: 'high', fact: { sources: [] } },
			],
		});
		const { output } = await runNode({ operation: 'verify', claim: 'Some claim' }, responder);
		expect((output[0].json as IDataObject).key_finding).toBe('');
	});

	describe('suggested_rewrite', () => {
		const completed = (findingExtra: IDataObject) =>
			verifyResponder({
				check_id: 'chk_1',
				status: 'completed',
				findings: [
					{ index: 0, verifier: 'fact', status: 'completed', verdict: 'Accurate', confidence: 'high', fact: { sources: [] }, ...findingExtra },
				],
			});

		it('passes the rewrite through on an inaccurate claim', async () => {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				verifyResponder(completedStatus),
			);
			expect((output[0].json as IDataObject).suggested_rewrite).toBe('The figure is closer to 4 million.');
		});

		it('reads "" when rewrite is null', async () => {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				completed({ suggestion: { rewrite: null } }),
			);
			expect(output[0].json).toHaveProperty('suggested_rewrite', '');
		});

		it('reads "" when suggestion is absent', async () => {
			const { output } = await runNode({ operation: 'verify', claim: 'Some claim' }, completed({}));
			expect((output[0].json as IDataObject).suggested_rewrite).toBe('');
		});

		it('reads "" for anything that is not a string', async () => {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				completed({ suggestion: { rewrite: { text: 'x' } } }),
			);
			expect((output[0].json as IDataObject).suggested_rewrite).toBe('');
		});
	});

	it('returns the verdict even when sources is not a list', async () => {
		const served = {
			check_id: 'chk_1',
			status: 'completed',
			findings: [
				{ index: 0, verifier: 'fact', status: 'completed', verdict: 'Inaccurate', confidence: 'high', fact: { sources: 'not a list' } },
			],
		};
		const { output } = await runNode({ operation: 'verify', claim: 'Some claim' }, verifyResponder(served));
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('completed');
		expect(json.citations).toEqual([]);
	});

	it('drops a null entry in sources instead of failing the item', async () => {
		const served = {
			check_id: 'chk_1',
			status: 'completed',
			findings: [
				{
					index: 0,
					verifier: 'fact',
					status: 'completed',
					verdict: 'Inaccurate',
					confidence: 'high',
					fact: { sources: [null, { title: 'Real', url: 'https://real.example' }] },
				},
			],
		};
		const { output } = await runNode({ operation: 'verify', claim: 'Some claim' }, verifyResponder(served));
		const citations = (output[0].json as IDataObject).citations as IDataObject[];
		expect(citations).toHaveLength(1);
		expect(citations[0].url).toBe('https://real.example');
	});

	it('omits audit by default and includes an empty object when requested', async () => {
		const withoutAudit = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			verifyResponder(completedStatus),
		);
		expect((withoutAudit.output[0].json as IDataObject).audit).toBeUndefined();

		const withAudit = await runNode(
			{ operation: 'verify', claim: 'Some claim', includeAudit: true },
			verifyResponder(completedStatus),
		);
		expect((withAudit.output[0].json as IDataObject).audit).toEqual({});
	});

	it('sends webhook_url and visibility on POST /check without deprecated depth or source_url', async () => {
		const { calls } = await runNode(
			{
				operation: 'verify',
				claim: 'Some claim',
				sourceUrl: 'https://origin.example/article',
				webhookUrl: 'https://hooks.example/lenz',
				visibility: 'unlisted',
				depth: 'low',
			},
			verifyResponder(completedStatus),
		);
		const submit = calls.find((c) => c.url === '/check');
		expect(submit?.body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'Some claim' }],
			suggest_edits: true,
			webhook_url: 'https://hooks.example/lenz',
			visibility: 'unlisted',
		});
	});

	it('returns the check_id / task_id without polling when Wait for Completion is off', async () => {
		const { output, calls } = await runNode(
			{ operation: 'verify', claim: 'Some claim', waitForCompletion: false },
			(options) => {
				if (options.url === '/check') {
					return { check_id: 'chk_1', status: 'queued' };
				}
				throw new Error(`unexpected request: ${options.method} ${options.url}`);
			},
		);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('queued');
		expect(json.task_id).toBe('chk_1');
		expect(json.check_id).toBe('chk_1');
		expect(json.chain_id).toBeNull();
		expect(calls).toHaveLength(1);
		expect((calls[0].body as IDataObject).wait).toBe(false);
	});

	it('skips empty claim input instead of failing the batch', async () => {
		const { output, httpMock } = await runNode({ operation: 'verify', claim: '' }, noCall);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('maps a failed terminal state to a status: failed result, not a thrown error', async () => {
		const responder = verifyResponder({
			check_id: 'chk_1',
			status: 'failed',
			failure: {
				code: 'upstream_unavailable',
				detail: 'Model providers are temporarily unavailable.',
				failure_class: 'upstream_unavailable',
				retryable: true,
			},
		});
		const { output } = await runNode({ operation: 'verify', claim: 'broken claim' }, responder);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('failed');
		expect(json.task_id).toBe('chk_1');
		expect(json.check_id).toBe('chk_1');
		expect(json.failure_reason).toBe('upstream_unavailable');
		expect(json.failure_class).toBe('upstream_unavailable');
		expect(json.retryable).toBe(true);
		expect(json.message).toContain('temporarily unavailable');
	});

	it('fails clearly when submit returns no check_id instead of polling a bad URL', async () => {
		const { ctx, calls } = createContext({ operation: 'verify', claim: 'Some claim' }, (options) => {
			if (options.url === '/check') {
				return { status: 'queued' };
			}
			throw new Error(`should not poll: ${options.url}`);
		});
		const node = new Lenz();
		await expect(node.execute.call(ctx)).rejects.toThrow(NodeOperationError);
		expect(calls).toHaveLength(1);
	});

	it('wraps an API error from the submit call in NodeApiError rather than swallowing it', async () => {
		const responder: Responder = () => {
			throw new Error('Unauthorized');
		};
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, responder);
		const node = new Lenz();
		await expect(node.execute.call(ctx)).rejects.toThrow(NodeApiError);
	});
});

describe('Lenz node - Get Verify Status routed onto GET /checks/{id}', () => {
	it('maps a completed check through the same shape as Verify (Deep)', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('GET');
			expect(options.url).toBe('/checks/chk_9');
			return {
				check_id: 'chk_9',
				verifier: 'fact',
				status: 'completed',
				findings: [
					{
						index: 0,
						verifier: 'fact',
						status: 'completed',
						statement: 'It opened in 1888.',
						verdict: 'Mostly inaccurate',
						confidence: 'high',
						rationale: 'Off by a year.',
						suggestion: { rewrite: 'It opened in 1889.' },
					},
				],
			};
		};
		const { output } = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, responder);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('completed');
		expect(json.passed).toBe(false);
		expect(json.key_finding).toBe('Off by a year.');
		expect(json.suggested_rewrite).toBe('It opened in 1889.');
	});

	it('reports an in-flight check as processing with its progress', async () => {
		const responder: Responder = () => ({
			check_id: 'chk_9',
			status: 'running',
			progress: { step: 'research', index: 3, total: 5, elapsed_seconds: 42, poll_after_seconds: 5 },
		});
		const { output } = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, responder);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('processing');
		expect(json.progress).toEqual({
			step: 'research',
			index: 3,
			total: 5,
			elapsed_seconds: 42,
			poll_after_seconds: 5,
		});
	});

	it('forwards only the whitelisted progress fields, never the evidence pool or cost', async () => {
		const responder: Responder = () => ({
			check_id: 'chk_9',
			status: 'running',
			progress: {
				step: 'research',
				index: 2,
				total: 5,
				content: { sources: [{ quote: 'a long untruncated quote' }] },
				step_stats: { research: { cost_eur: 0.0412 } },
				anything_new: 'must not pass either',
			},
		});
		const { output } = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, responder);
		const progress = (output[0].json as IDataObject).progress as IDataObject;
		expect(progress).toEqual({ step: 'research', index: 2, total: 5 });
		expect(progress).not.toHaveProperty('content');
		expect(progress).not.toHaveProperty('step_stats');
		expect(progress).not.toHaveProperty('anything_new');
	});

	it('leaves an absent progress field absent rather than null', async () => {
		const responder: Responder = () => ({
			check_id: 'chk_9',
			status: 'running',
			progress: { step: 'framing' },
		});
		const { output } = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, responder);
		const progress = (output[0].json as IDataObject).progress as IDataObject;
		expect(progress).toEqual({ step: 'framing' });
		expect(progress).not.toHaveProperty('index');
	});

	it('tolerates a progress that is missing or not an object', async () => {
		for (const progress of [undefined, null, 'research', 42, ['step']]) {
			const responder: Responder = () => ({ check_id: 'chk_9', status: 'running', progress });
			const { output } = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, responder);
			expect((output[0].json as IDataObject).progress).toEqual({});
		}
	});

	it('skips an empty task ID', async () => {
		const { output, httpMock } = await runNode({ operation: 'verifyStatus', taskId: '' }, noCall);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});
});

describe('Lenz node - Submit Verify Batch routed onto POST /check', () => {
	it('submits homogeneous batch to one POST /check and preserves per-claim identity on Get Status', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('POST');
			expect(options.url).toBe('/check');
			expect(options.body).toEqual({
				verifier: 'fact',
				items: [{ statement: 'Claim one' }, { statement: 'Claim two' }],
				wait: false,
				suggest_edits: true,
			});
			return { check_id: 'chk_batch_1', status: 'queued' };
		};
		const { output } = await runNode(
			{
				operation: 'verifyBatch',
				batchClaims: {
					claim: [{ text: 'Claim one' }, { text: 'Claim two' }],
				},
			},
			responder,
		);
		expect(output).toHaveLength(2);
		expect(output[0].json).toEqual({
			batch_id: 'chk_batch_1',
			check_id: 'chk_batch_1',
			task_id: 'chk_batch_1:0',
			claim_text: 'Claim one',
			status: 'queued',
			partial: false,
		});
		expect(output[1].json).toEqual({
			batch_id: 'chk_batch_1',
			check_id: 'chk_batch_1',
			task_id: 'chk_batch_1:1',
			claim_text: 'Claim two',
			status: 'queued',
			partial: false,
		});

		// Polling each returned task_id resolves its own finding even when findings[] is priority-sorted
		const checkBody: IDataObject = {
			check_id: 'chk_batch_1',
			verifier: 'fact',
			status: 'completed',
			result: 'issues_found',
			findings: [
				{ index: 1, verifier: 'fact', status: 'completed', statement: 'Claim two', verdict: 'Inaccurate', confidence: 'high' },
				{ index: 0, verifier: 'fact', status: 'completed', statement: 'Claim one', verdict: 'Accurate', confidence: 'high' },
			],
		};
		const first = await runNode({ operation: 'verifyStatus', taskId: 'chk_batch_1:0' }, (opts) => {
			expect(opts.url).toBe('/checks/chk_batch_1');
			return checkBody;
		});
		const second = await runNode({ operation: 'verifyStatus', taskId: 'chk_batch_1:1' }, (opts) => {
			expect(opts.url).toBe('/checks/chk_batch_1');
			return checkBody;
		});
		expect(first.output[0].json).toMatchObject({
			claim: 'Claim one',
			verdict: 'True',
			passed: true,
			verification_id: 'chk_batch_1:0',
			check_id: 'chk_batch_1',
		});
		expect(second.output[0].json).toMatchObject({
			claim: 'Claim two',
			verdict: 'False',
			passed: false,
			verification_id: 'chk_batch_1:1',
			check_id: 'chk_batch_1',
		});

		// Passing the polled composite verification_id into getVerification resolves the exact claim
		const fetchedSecond = await runNode({ operation: 'getVerification', verificationId: 'chk_batch_1:1' }, (opts) => {
			expect(opts.url).toBe('/checks/chk_batch_1');
			return checkBody;
		});
		expect(fetchedSecond.output[0].json).toMatchObject({
			claim: 'Claim two',
			verdict: 'False',
			verification_id: 'chk_batch_1:1',
		});

		// Missing finding index does not substitute another claim's verdict
		const partialFindings = await runNode({ operation: 'verifyStatus', taskId: 'chk_batch_1:0' }, () => ({
			check_id: 'chk_batch_1',
			status: 'completed',
			findings: [{ index: 1, verifier: 'fact', status: 'completed', statement: 'Claim two', verdict: 'Inaccurate' }],
		}));
		expect(partialFindings.output[0].json).toMatchObject({ verdict: null, passed: null, claim: '' });

		// Cancel Verification and Delete Verification refuse indexed multi-claim IDs instead of mutating sibling claims
		await expect(
			runNode({ operation: 'cancelVerification', taskId: 'chk_batch_1:1' }, noCall),
		).rejects.toThrow(/Cannot cancel a single claim from a multi-claim check/);
		await expect(
			runNode({ operation: 'deleteVerification', verificationId: 'chk_batch_1:1' }, noCall),
		).rejects.toThrow(/Cannot delete a single claim from a multi-claim check/);
	});

	it('splits batches when per-row visibility or language differs so private rows are never widened to unlisted', async () => {
		let seq = 0;
		const { calls, output } = await runNode(
			{
				operation: 'verifyBatch',
				visibility: 'unlisted',
				batchClaims: {
					claim: [
						{ text: 'Public-link claim' },
						{ text: 'Confidential claim', visibility: 'private' },
						{ text: 'Spanish claim', language: 'es' },
					],
				},
			},
			() => ({ check_id: `chk_g${++seq}`, status: 'queued' }),
		);
		expect(calls).toHaveLength(3);
		expect(calls[0].body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'Public-link claim' }],
			wait: false,
			suggest_edits: true,
			visibility: 'unlisted',
		});
		expect(calls[1].body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'Confidential claim' }],
			wait: false,
			suggest_edits: true,
			visibility: 'private',
		});
		expect(calls[2].body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'Spanish claim' }],
			wait: false,
			suggest_edits: true,
			visibility: 'unlisted',
			language: 'es',
		});
		expect(output.map((o) => o.json.claim_text)).toEqual([
			'Public-link claim',
			'Confidential claim',
			'Spanish claim',
		]);
		expect(output[1].json.check_id).toBe('chk_g2');
	});

	it('retains all accepted check IDs when a split batch partially fails under Continue On Fail', async () => {
		let seq = 0;
		const { output } = await runNode(
			{
				operation: 'verifyBatch',
				visibility: 'unlisted',
				batchClaims: {
					claim: [
						{ text: 'Claim 1' },
						{ text: 'Claim 2', visibility: 'private' },
						{ text: 'Claim 3', language: 'es' },
					],
				},
			},
			() => {
				seq += 1;
				if (seq === 3) throw apiError(402, { code: 'no_credits', detail: 'Out of checks.' });
				return { check_id: `chk_part_${seq}`, status: 'queued' };
			},
			true,
		);
		expect(output[0].json).toMatchObject({
			batch_id: 'chk_part_1',
			accepted_check_ids: ['chk_part_1', 'chk_part_2'],
			status_code: 402,
		});
	});

	it('sends batch-wide webhook_url, visibility, and language without deprecated depth', async () => {
		const { calls } = await runNode(
			{
				operation: 'verifyBatch',
				language: 'fr',
				webhookUrl: ' https://example.com/hook ',
				visibility: 'private',
				depth: 'low',
				batchClaims: {
					claim: [{ text: ' Claim one ' }, { text: 'Claim two' }, { text: 42 }],
				},
			},
			() => ({ check_id: 'chk_b', status: 'queued' }),
		);
		expect(calls[0].body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'Claim one' }, { statement: 'Claim two' }, { statement: '42' }],
			wait: false,
			suggest_edits: true,
			language: 'fr',
			webhook_url: 'https://example.com/hook',
			visibility: 'private',
		});
	});

	it('rejects a batch larger than the API maximum before making a request', async () => {
		const entries = Array.from({ length: 21 }, (_, i) => ({ text: `Claim ${i}` }));
		const { ctx, httpMock } = createContext(
			{ operation: 'verifyBatch', batchClaims: { claim: entries } },
			noCall,
		);
		const node = new Lenz();
		await expect(node.execute.call(ctx)).rejects.toThrow(NodeOperationError);
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('fails clearly when POST /check returns no check_id', async () => {
		const { ctx } = createContext(
			{ operation: 'verifyBatch', batchClaims: { claim: [{ text: 'Claim one' }] } },
			() => ({ status: 'queued' }),
		);
		await expect(new Lenz().execute.call(ctx)).rejects.toThrow(/returned no check_id/);
	});

	it('skips a batch with no usable claims', async () => {
		const { output, httpMock } = await runNode(
			{ operation: 'verifyBatch', batchClaims: { claim: [{ text: '  ' }] } },
			noCall,
		);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});
});

describe('Lenz node - Select Claims (retired)', () => {
	it('throws a clear actionable NodeOperationError without making any HTTP call', async () => {
		const { ctx, httpMock } = createContext(
			{ operation: 'select', taskId: 'task_1', selectedClaims: ['Claim one'] },
			noCall,
		);
		await expect(new Lenz().execute.call(ctx)).rejects.toThrow(/Select Claims has been retired/);
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('emits an error item when continueOnFail is enabled', async () => {
		const { output, httpMock } = await runNode(
			{ operation: 'select', taskId: 'task_1', selectedClaims: ['Claim one'] },
			noCall,
			true,
		);
		expect(output[0].json.error).toMatch(/Select Claims has been retired/);
		expect(httpMock).not.toHaveBeenCalled();
	});
});

describe('Lenz node - Extract Claims', () => {
	it('skips empty text input instead of failing the batch', async () => {
		const { output, httpMock } = await runNode({ operation: 'extract', text: '  ' }, noCall);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('sends the focus hint, with its whitespace collapsed', async () => {
		const { calls } = await runNode(
			{ operation: 'extract', text: 'Some text', focus: '  market size,\n  growth  ' },
			() => ({ status: 'ready' }),
		);
		expect(calls[0].body).toEqual({ text: 'Some text', focus: 'market size, growth' });
	});

	it('measures the focus after collapsing, so padding alone cannot fail it', async () => {
		// 451 raw characters that collapse to 252. The API counts the
		// collapsed length, so rejecting this locally would refuse a focus the
		// user correctly counted as under the limit.
		const padded = 'a'.repeat(250) + ' '.repeat(200) + 'b';
		const { calls } = await runNode(
			{ operation: 'extract', text: 'Some text', focus: padded },
			() => ({ status: 'ready' }),
		);
		expect(((calls[0].body as IDataObject).focus as string).length).toBe(252);
	});

	it('rejects an over-long focus before spending a request on it', async () => {
		// Refused, never truncated: a silently shortened focus returns a
		// subset of the claims with nothing to show that it happened.
		const { ctx, httpMock } = createContext(
			{ operation: 'extract', text: 'Some text', focus: 'a '.repeat(200) },
			noCall,
		);
		const node = new Lenz();
		// Our own validation, so a NodeOperationError (see #23).
		await expect(node.execute.call(ctx)).rejects.toThrow(NodeOperationError);
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('explains a no_match instead of returning a bare empty list', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text', focus: 'unrelated topic' },
			() => ({ status: 'no_match', statements: [] }),
		);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('no_match');
		expect(json.identified_claims).toEqual([]);
		expect(json.message).toContain('none fall within the focus');
	});

	it('adds no message to an extraction that did match', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => ({ status: 'ready', statements: [{ statement: 'A' }] }),
		);
		expect(output[0].json).not.toHaveProperty('message');
	});

	it('passes through the raw extract response, plus its own keys and the not_a_claim flag', async () => {
		const responder: Responder = (options) => {
			expect(options.url).toBe('/extract');
			return {
				status: 'ready',
				statements: [{ statement: 'Claim A' }, { statement: 'Claim B' }],
			};
		};
		const { output } = await runNode({ operation: 'extract', text: 'Claim A. Claim B.' }, responder);
		expect(output[0].json).toMatchObject({
			status: 'ready',
			statement: 'Claim A',
			statements: [{ statement: 'Claim A' }, { statement: 'Claim B' }],
			claims: [{ claim: 'Claim A' }, { claim: 'Claim B' }],
			claim: 'Claim A',
			identified_claims: ['Claim A', 'Claim B'],
			candidate_claims: [],
			locations: null,
			not_a_claim: false,
		});
	});

	it('says not_a_claim, its own word, when nothing can be checked', async () => {
		const { output } = await runNode({ operation: 'extract', text: 'Hello.' }, () => ({
			status: 'no_checkable_claim',
			statements: [],
		}));
		expect(output[0].json).toMatchObject({ status: 'not_a_claim', claim: '', not_a_claim: true });
	});

	describe('Locate Claims', () => {
		const located = {
			status: 'ready',
			statements: [
				{ statement: 'Alpha rose 5% in 2024.', positions: [{ start: 0, end: 22, text: 'Alpha rose 5% in 2024.' }] },
				{ statement: 'Beta fell 3% last year.', positions: [{ start: 23, end: 46, text: 'Beta fell 3% last year.' }] },
			],
		};

		it('sends no locate key while it is off', async () => {
			const { calls } = await runNode({ operation: 'extract', text: 'Some text' }, () => ({ status: 'ready' }));
			expect(calls[0].body).toEqual({ text: 'Some text' });
		});

		it('asks for locate and lists every claim with its positions', async () => {
			const { calls, output } = await runNode(
				{ operation: 'extract', text: 'Alpha rose 5% in 2024. Beta fell 3% last year.', locate: true },
				() => located,
			);
			expect(calls[0].body).toEqual({ text: 'Alpha rose 5% in 2024. Beta fell 3% last year.', locate: true });
			expect((output[0].json as IDataObject).locations).toEqual([
				{ statement: 'Alpha rose 5% in 2024.', claim: 'Alpha rose 5% in 2024.', positions: [{ start: 0, end: 22, text: 'Alpha rose 5% in 2024.' }] },
				{ statement: 'Beta fell 3% last year.', claim: 'Beta fell 3% last year.', positions: [{ start: 23, end: 46, text: 'Beta fell 3% last year.' }] },
			]);
		});

		it('says [] when every claim was dropped for not being in the text', async () => {
			const { output } = await runNode({ operation: 'extract', text: 'x', locate: true }, () => ({
				status: 'no_checkable_claim',
				statements: [],
			}));
			expect(output[0].json).toMatchObject({ status: 'not_a_claim', locations: [], not_a_claim: true });
		});

		it('keeps locations null when Lenz could not locate the claims', async () => {
			const { output } = await runNode({ operation: 'extract', text: 'x', locate: true }, () => ({
				status: 'ready',
				statements: [
					{ statement: 'Alpha rose 5% in 2024.', positions: null },
					{ statement: 'Beta fell 3% last year.', positions: null },
				],
			}));
			const json = output[0].json as IDataObject;
			expect(json.locations).toBeNull();
			expect(json.identified_claims).toEqual(['Alpha rose 5% in 2024.', 'Beta fell 3% last year.']);
		});

		it('puts positions back on the field as written when it starts with blank lines', async () => {
			// The node sends the trimmed text; Lenz counts from its first character.
			const field = '\n\n  Alpha rose 5% in 2024. 🚀 Beta fell 3%.';
			const { calls, output } = await runNode({ operation: 'extract', text: field, locate: true }, () => ({
				status: 'ready',
				statements: [
					{ statement: 'Alpha rose 5% in 2024.', positions: [{ start: 0, end: 22, text: 'Alpha rose 5% in 2024.' }] },
					{ statement: 'Beta fell 3%.', positions: [{ start: 25, end: 38, text: 'Beta fell 3%.' }] },
				],
			}));
			expect((calls[0].body as IDataObject).text).toBe('Alpha rose 5% in 2024. 🚀 Beta fell 3%.');
			const locations = (output[0].json as IDataObject).locations as Array<{ positions: IDataObject[] }>;
			const chars = Array.from(field);
			for (const { positions } of locations) {
				for (const p of positions) {
					expect(chars.slice(p.start as number, p.end as number).join('')).toBe(p.text);
				}
			}
			expect(locations[0].positions[0]).toEqual({ start: 4, end: 26, text: 'Alpha rose 5% in 2024.' });
			// The raw claims carry the same offsets, so the two keys never disagree.
			const claims = (output[0].json as IDataObject).claims as Array<{ positions: IDataObject[] }>;
			expect(claims.map((c) => c.positions)).toEqual(locations.map((l) => l.positions));
		});

		it('leaves null offsets null when shifting (a URL answer)', async () => {
			const { output } = await runNode(
				{ operation: 'extract', text: '  https://example.com/article', locate: true },
				() => ({ status: 'ready', statements: [{ statement: 'A', positions: [{ start: null, end: null, text: 'A' }] }] }),
			);
			expect((output[0].json as IDataObject).locations).toEqual([
				{ statement: 'A', claim: 'A', positions: [{ start: null, end: null, text: 'A' }] },
			]);
		});

		it('keeps locations null on a Focus no_match, which is not about locating', async () => {
			const { output } = await runNode(
				{ operation: 'extract', text: 'Some text', focus: 'unrelated', locate: true },
				() => ({ status: 'no_match', statements: [] }),
			);
			expect(output[0].json).toMatchObject({ status: 'no_match', locations: null });
		});

		it('keeps locations null for an empty answer while it is off', async () => {
			const { output } = await runNode({ operation: 'extract', text: 'x' }, () => ({
				status: 'no_checkable_claim',
				statements: [],
			}));
			expect((output[0].json as IDataObject).locations).toBeNull();
		});
	});
});

// `auto` is a request value the API understands on assess, verify and extract. The
// field is free text, so the node has to send it exactly as typed, and keep
// sending no `language` key at all when the field is empty.
describe('Lenz node - Language "auto"', () => {
	const verifyResponder: Responder = (options) => {
		if (options.method === 'POST' && options.url === '/check') return { check_id: 'chk_1', status: 'queued' };
		if (options.method === 'GET' && options.url === '/checks/chk_1') {
			return {
				check_id: 'chk_1',
				status: 'completed',
				findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'c', verdict: 'Accurate' }],
			};
		}
		throw new Error(`unexpected request: ${options.method} ${options.url}`);
	};
	const assessResponder: Responder = () => ({
		check_id: 'chk_a',
		status: 'completed',
		findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'A', verdict: 'Accurate', confidence: 'high' }],
	});
	const extractResponder: Responder = () => ({
		status: 'ready',
		language: 'de',
		statements: [{ statement: 'Berlin ist die Hauptstadt.' }],
	});

	const cases: Array<[string, Record<string, unknown>, Responder, string]> = [
		['assess', { operation: 'assess', text: 'Berlin ist die Hauptstadt.' }, assessResponder, '/check'],
		['verify', { operation: 'verify', claim: 'Berlin ist die Hauptstadt.' }, verifyResponder, '/check'],
		['extract', { operation: 'extract', text: 'Berlin ist die Hauptstadt.' }, extractResponder, '/extract'],
	];

	const languageCopies = () =>
		new Lenz().description.properties.filter(
			(p) => p.name === 'language' && p.displayOptions?.show?.operation !== undefined,
		);
	const versionCondition = (p: { displayOptions?: { show?: Record<string, unknown> } }) =>
		p.displayOptions?.show?.['@version'];

	// A workflow saved on 1 to 1.3 may hold any typed value (`Es`, `es-ES`, `ja`).
	// In a dropdown that reads as an invalid option and n8n blocks a manual run,
	// so those versions keep the free-text field exactly as it shipped.
	it('stays a free-text field on node versions 1 to 1.3', () => {
		const [freeText] = languageCopies().filter((p) => p.type === 'string');
		expect(freeText.default).toBe('');
		expect(freeText.placeholder).toBe('Es');
		expect(versionCondition(freeText)).toEqual([{ _cnd: { lt: 1.4 } }]);
		expect(freeText.displayOptions?.show?.operation).toEqual([
			'assess',
			'extract',
			'verify',
			'verifyBatch',
			'reviewDraft',
			'checkCitations',
		]);
		expect(freeText.description).toContain('`auto`');
		expect(freeText.description).toContain('Assess, Verify, Extract and Review Draft');
	});

	it('offers the 39 supported languages as options from node version 1.4, with auto only where it is accepted', () => {
		const dropdowns = languageCopies().filter((p) => p.type === 'options');
		expect(dropdowns).toHaveLength(2);
		const [withAuto, withoutAuto] = dropdowns;
		for (const copy of dropdowns) {
			expect(copy.default).toBe('');
			expect(versionCondition(copy)).toEqual([{ _cnd: { gte: 1.4 } }]);
			expect(copy.description).not.toMatch(/\benter\b/i);
		}
		expect(withAuto.displayOptions?.show?.operation).toEqual([
			'assess',
			'extract',
			'verify',
			'reviewDraft',
			'check',
		]);
		const withAutoValues = (withAuto.options as Array<{ value: string }>).map((o) => o.value);
		expect(withAutoValues.slice(0, 2)).toEqual(['', 'auto']);
		expect(withAutoValues).toHaveLength(41);

		expect(withoutAuto.displayOptions?.show?.operation).toEqual(['verifyBatch', 'checkCitations']);
		const withoutAutoValues = (withoutAuto.options as Array<{ value: string }>).map((o) => o.value);
		expect(withoutAutoValues[0]).toBe('');
		expect(withoutAutoValues).not.toContain('auto');
		expect(withoutAutoValues).toHaveLength(40);
	});

	it('keeps the per-claim Submit Batch Language free text before 1.4 and a dropdown from 1.4', () => {
		const batchClaims = new Lenz().description.properties.find((p) => p.name === 'batchClaims');
		const values = (batchClaims?.options as INodePropertyCollection[])[0].values;
		const copies = values.filter((v) => v.name === 'language');
		expect(copies.map((c) => [c.type, versionCondition(c)])).toEqual([
			['string', [{ _cnd: { lt: 1.4 } }]],
			['options', [{ _cnd: { gte: 1.4 } }]],
		]);
		const itemValues = (copies[1].options as INodePropertyOptions[]).map((o) => o.value);
		expect(itemValues[0]).toBe('');
		expect(itemValues).not.toContain('auto');
		expect(itemValues).toHaveLength(40);
	});

	// Auto picked on Assess stays saved when a 1.4 node is switched to an
	// operation whose list has no Auto. Refused before anything is sent.
	it.each([
		['verifyBatch', { operation: 'verifyBatch', batchClaims: { claim: [{ text: 'Claim one' }] } }],
		['checkCitations', { operation: 'checkCitations', citationInput: 'text', citationText: 'See [1].' }],
	])('refuses a carried-over auto on %s at node version 1.4 without calling the API', async (_op, params) => {
		const ctx = createContext({ ...params, language: 'auto' }, noCall, false, 1, { typeVersion: 1.4 });
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/Auto, which Verify Batch and Check Citations do not support/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it.each(['Auto', ' auto ', 'AUTO'])('refuses %j from an expression on Verify Batch at node version 1.4', async (value) => {
		const ctx = createContext(
			{ operation: 'verifyBatch', batchClaims: { claim: [{ text: 'Claim one' }] }, language: value },
			noCall,
			false,
			1,
			{ typeVersion: 1.4 },
		);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/do not support/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it('leaves a version 1.3 node sending auto as typed, as it always did', async () => {
		const { calls } = await runNode(
			{ operation: 'verifyBatch', batchClaims: { claim: [{ text: 'Claim one' }] }, language: 'auto', waitForCompletion: false },
			() => ({ check_id: 'chk_b1', status: 'queued' }),
			false,
			1,
			{ typeVersion: 1.3 },
		);
		expect((calls[0].body as IDataObject).language).toBe('auto');
	});

	it.each(cases)('sends auto unchanged as body.language on %s', async (_op, params, responder, url) => {
		const { calls } = await runNode({ ...params, language: 'auto' }, responder);
		const submit = calls.find((c) => c.method === 'POST' && c.url === url);
		expect((submit?.body as IDataObject).language).toBe('auto');
	});

	it('returns the language Extract reports for its claims', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'Berlin ist die Hauptstadt.', language: 'auto' },
			extractResponder,
		);
		expect(output[0].json.language).toBe('de');
	});

	it.each(cases)('sends no language key on %s when the field is empty', async (_op, params, responder, url) => {
		const { calls } = await runNode({ ...params, language: '' }, responder);
		const submit = calls.find((c) => c.method === 'POST' && c.url === url);
		expect(submit?.body).toBeDefined();
		expect(submit?.body as IDataObject).not.toHaveProperty('language');
	});
});

describe('Lenz node - stored verifications routed onto /checks', () => {
	it('maps a fetched check through the shared verification shape', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('GET');
			expect(options.url).toBe('/checks/chk_5');
			return {
				check_id: 'chk_5',
				verifier: 'fact',
				status: 'completed',
				findings: [
					{
						index: 0,
						verifier: 'fact',
						status: 'completed',
						statement: 'Broad claim.',
						verdict: 'Mostly accurate',
						confidence: 'high',
						rationale: 'Broadly right.',
						suggestion: { rewrite: null },
						fact: { sources: [] },
					},
				],
			};
		};
		const { output } = await runNode(
			{ operation: 'getVerification', verificationId: 'chk_5' },
			responder,
		);
		const json = output[0].json as IDataObject;
		expect(json.passed).toBe(true);
		expect(json.key_finding).toBe('Broadly right.');
		expect(json.suggested_rewrite).toBe('');
		expect(json.audit).toBeUndefined();
	});

	it('reports a stored failure as failed rather than completed', async () => {
		const responder: Responder = () => ({
			check_id: 'chk_9',
			status: 'failed',
			failure: {
				code: 'upstream_unavailable',
				detail: 'Providers unavailable.',
				failure_class: 'upstream_unavailable',
				retryable: true,
			},
		});
		const { output } = await runNode(
			{ operation: 'getVerification', verificationId: 'chk_9' },
			responder,
		);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('failed');
		expect(json.check_id).toBe('chk_9');
		expect(json.verification_id).toBe('chk_9');
		expect(json.failure_reason).toBe('upstream_unavailable');
		expect(json.failure_class).toBe('upstream_unavailable');
		expect(json.retryable).toBe(true);
		expect(json.passed).toBeNull();
	});

	it('deletes an owned check via DELETE /checks/{id}', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('DELETE');
			expect(options.url).toBe('/checks/chk_5');
			return { ok: true };
		};
		const { output } = await runNode(
			{ operation: 'deleteVerification', verificationId: 'chk_5' },
			responder,
		);
		expect(output[0].json).toEqual({ ok: true });
	});

	it('returns each listed fact check as its own item via GET /checks?verifier=fact, honouring the limit', async () => {
		const responder: Responder = (options) => {
			expect(options.url).toBe('/checks');
			expect(options.qs).toEqual({ page: 1, page_size: 2, verifier: 'fact' });
			return {
				items: [
					{ check_id: 'a', verifier: 'fact', status: 'completed', result: 'clean' },
					{ check_id: 'b', verifier: 'fact', status: 'completed', result: 'issues_found' },
				],
				total: 10,
				page: 1,
				page_size: 2,
			};
		};
		const { output, calls } = await runNode({ operation: 'listVerifications', limit: 2 }, responder);
		expect(output).toHaveLength(2);
		expect(output[0].json).toMatchObject({ check_id: 'a', verification_id: 'a', passed: true });
		expect(output[1].json).toMatchObject({ check_id: 'b', verification_id: 'b', passed: false });
		expect(calls).toHaveLength(1);
	});

	it('pages through every check when Return All is set', async () => {
		const firstPage = Array.from({ length: 100 }, (_, i) => ({ check_id: `a${i}`, status: 'completed', result: 'clean' }));
		const secondPage = Array.from({ length: 50 }, (_, i) => ({ check_id: `b${i}`, status: 'completed', result: 'clean' }));
		const responder: Responder = (options) => {
			const page = (options.qs as IDataObject).page as number;
			expect((options.qs as IDataObject).page_size).toBe(100);
			return {
				items: page === 1 ? firstPage : secondPage,
				total: 150,
				page,
				page_size: 100,
			};
		};
		const { output, calls } = await runNode(
			{ operation: 'listVerifications', returnAll: true },
			responder,
		);
		expect(output).toHaveLength(150);
		expect(calls).toHaveLength(2);
	});

	it('keeps page_size constant past 100 so a Limit never duplicates or skips rows', async () => {
		const all = Array.from({ length: 200 }, (_, i) => ({ check_id: `v${i}`, status: 'completed', result: 'clean' }));
		const responder: Responder = (options) => {
			const { page, page_size } = options.qs as { page: number; page_size: number };
			const start = (page - 1) * page_size;
			return { items: all.slice(start, start + page_size), total: all.length, page, page_size };
		};

		const { output, calls } = await runNode({ operation: 'listVerifications', limit: 150 }, responder);

		const ids = output.map((o) => (o.json as IDataObject).verification_id);
		expect(ids).toHaveLength(150);
		expect(new Set(ids).size).toBe(150);
		expect(ids[0]).toBe('v0');
		expect(ids[149]).toBe('v149');
		const sizes = calls.map((c) => (c.qs as IDataObject).page_size);
		expect(new Set(sizes).size).toBe(1);
	});

	it('retired listRelated throws a clear actionable error without calling the API', async () => {
		const { ctx, httpMock } = createContext(
			{ operation: 'listRelated', verificationId: 'ver_5', relatedLimit: 3 },
			noCall,
		);
		await expect(new Lenz().execute.call(ctx)).rejects.toThrow(/List Related has been retired/);
		expect(httpMock).not.toHaveBeenCalled();
	});

	it('skips a missing verification ID', async () => {
		const { output, httpMock } = await runNode(
			{ operation: 'getVerification', verificationId: '' },
			noCall,
		);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
		expect(httpMock).not.toHaveBeenCalled();
	});
});

describe('Lenz node - Check Usage', () => {
	it('passes through the raw usage response', async () => {
		const responder: Responder = (options) => {
			expect(options.method).toBe('GET');
			expect(options.url).toBe('/me/usage');
			return { plan: 'free', verify: { remaining: 9 } };
		};
		const { output } = await runNode({ operation: 'usage' }, responder);
		expect(output[0].json).toEqual({ plan: 'free', verify: { remaining: 9 } });
	});
});

describe('Lenz node - client identification', () => {
	it('sends a User-Agent identifying the n8n node on every request', async () => {
		const { calls } = await runNode({ operation: 'usage' }, () => ({ plan: 'free' }));
		expect(calls[0].headers?.['User-Agent']).toMatch(/^n8n-nodes-lenz\//);
	});

	it('reports the version in package.json, not the last one someone typed', async () => {
		// The header exists so Lenz can attribute API usage to this node, which
		// only works if the version is true. A prefix match cannot catch a stale
		// constant: the 0.3.0 bump landed with the header still saying 0.2.1
		// and CI stayed green, which is what this assertion exists to stop.
		const { calls } = await runNode({ operation: 'usage' }, () => ({ plan: 'free' }));
		expect(calls[0].headers?.['User-Agent']).toBe(`n8n-nodes-lenz/${packageJson.version}`);
	});

	it('pins the API version it was built against', async () => {
		const { calls } = await runNode({ operation: 'usage' }, () => ({ plan: 'free' }));
		expect(calls[0].headers?.['X-Lenz-API-Version']).toBe('2026-10-11');
		expect(API_VERSION).toBe('2026-10-11');
	});

	// n8n keeps a saved node on the version it was added with and runs this
	// package's code for it, so every version asks for the same API version and
	// keeps its own output keys.
	it('every node version asks for API version 2026-10-11', async () => {
		const versions = new Lenz().description.version as number[];
		expect(versions).toEqual([1, 1.1, 1.2, 1.3, 1.4, 2]);
		for (const typeVersion of [...versions, undefined]) {
			for (const operation of ['usage', 'assess', 'verify']) {
				const { calls } = await runNode(
					{ operation, authentication: 'apiKey', text: 'x', claim: 'x', waitForCompletion: false },
					() => ({ plan: 'free', check_id: 'chk_1', status: 'completed', findings: [] }),
					false,
					1,
					{ typeVersion },
				);
				expect(calls.length).toBeGreaterThan(0);
				for (const call of calls) expect(call.headers?.['X-Lenz-API-Version']).toBe('2026-10-11');
			}
		}
	});
});

describe('Lenz node - idempotency', () => {
	const assessResponder: Responder = () => ({
		check_id: 'chk_idem',
		status: 'completed',
		findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'A', verdict: 'Accurate', confidence: 'high' }],
	});

	it('sends an Idempotency-Key on billable POSTs so a retry cannot double-charge', async () => {
		const { calls } = await runNode({ operation: 'assess', text: 'some text' }, assessResponder);
		// The third segment is the node's identity, hashed — see the non-ASCII
		// test below for why it is not the name.
		expect(calls[0].headers?.['Idempotency-Key']).toMatch(
			/^n8n:exec-1:[0-9a-z]+:assess:0:[0-9a-z]+$/,
		);
	});

	it.each([
		['Cyrillic', 'Проверка'],
		['CJK', '検証'],
		['an emoji', 'Lenz ✅'],
		['Latin-1', 'Prüfung Vérification'],
	])('keeps the key ASCII when the node name contains %s', async (_label, nodeName) => {
		// Node refuses a header value containing anything above U+00FF, so a node
		// named in Cyrillic, CJK, Greek, Hebrew, Arabic or with an emoji failed
		// every billable POST before the request left the machine, with an error
		// naming the header rather than the node.
		//
		// Latin-1 is in the list because it was NOT affected — `Prüfung` and
		// `Vérification` always went through — and the first version of this fix
		// used exactly those two as its examples. Pinning the case that never
		// broke keeps the boundary honest if anyone narrows the hash later.
		const { calls } = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			name: nodeName,
		});
		const key = calls[0].headers?.['Idempotency-Key'] as string;
		expect(key).toBeTruthy();
		expect(key).toMatch(/^[ -~]+$/);
	});

	it('falls back to the name when the node id is an empty string', async () => {
		// `??` would let '' through as the identity, so two nodes in one execution
		// running the same operation on the same body would share a key and the
		// second would get the first's replayed answer — the collision 0.2.0 was
		// released to fix.
		const one = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			id: '', name: 'First',
		});
		const two = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			id: '', name: 'Second',
		});
		expect(one.calls[0].headers?.['Idempotency-Key']).not.toBe(two.calls[0].headers?.['Idempotency-Key']);
	});

	it('does not send the node name to the API', async () => {
		// A node named after a customer or a project would otherwise be on every
		// request this node makes.
		const { calls } = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			name: 'Acme merger due diligence',
		});
		expect(calls[0].headers?.['Idempotency-Key']).not.toContain('Acme');
	});

	it('keys on the node id, so a rename mid-execution does not change the key', async () => {
		const before = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			id: 'a1b2c3', name: 'Check the claim',
		});
		const after = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, {
			id: 'a1b2c3', name: 'Renamed halfway through',
		});
		expect(before.calls[0].headers?.['Idempotency-Key']).toBe(after.calls[0].headers?.['Idempotency-Key']);
	});

	it('still separates two different nodes in one execution', async () => {
		// The key exists to keep separate calls apart; hashing the identity must
		// not collapse two nodes into one.
		const one = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, { id: 'node-one' });
		const two = await runNode({ operation: 'assess', text: 'some text' }, assessResponder, false, 1, { id: 'node-two' });
		expect(one.calls[0].headers?.['Idempotency-Key']).not.toBe(two.calls[0].headers?.['Idempotency-Key']);
	});

	it('repeats the same key for identical input so a retry replays instead of re-charging', async () => {
		const first = await runNode({ operation: 'assess', text: 'some text' }, assessResponder);
		const second = await runNode({ operation: 'assess', text: 'some text' }, assessResponder);
		expect(first.calls[0].headers?.['Idempotency-Key']).toBe(
			second.calls[0].headers?.['Idempotency-Key'],
		);
	});

	it('scopes the key per item so separate claims are charged separately', async () => {
		const { calls } = await runNode(
			{ operation: 'assess', text: 'some text' },
			assessResponder,
			false,
			2,
		);
		const keys = calls.map((c) => c.headers?.['Idempotency-Key']);
		expect(keys[0]).toMatch(/:assess:0:/);
		expect(keys[1]).toMatch(/:assess:1:/);
		expect(keys[0]).not.toBe(keys[1]);
	});

	it('varies the key with the request body, so a re-run of the node cannot collide', async () => {
		// "Loop Over Items" and AI Agent tool calls re-execute the node inside the
		// same execution, restarting itemIndex at 0. Keyed on position alone both
		// runs would send one key with two different bodies, which the API rejects
		// with 422 (or 409 while the first is still in flight).
		const runA = await runNode({ operation: 'assess', text: 'first batch' }, assessResponder);
		const runB = await runNode({ operation: 'assess', text: 'second batch' }, assessResponder);
		expect(runA.calls[0].headers?.['Idempotency-Key']).not.toBe(
			runB.calls[0].headers?.['Idempotency-Key'],
		);
	});

	it('does not send an Idempotency-Key on reads', async () => {
		const { calls } = await runNode({ operation: 'usage' }, () => ({ plan: 'free' }));
		expect(calls[0].headers?.['Idempotency-Key']).toBeUndefined();
	});

	it('keeps the submit key off the status polls of one verification', async () => {
		const { calls } = await runNode({ operation: 'verify', claim: 'Some claim' }, (options) => {
			if (options.url === '/check') {
				return { check_id: 'chk_1', status: 'queued' };
			}
			return {
				check_id: 'chk_1',
				status: 'completed',
				findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'Some claim', verdict: 'Accurate' }],
			};
		});
		expect(calls[0].headers?.['Idempotency-Key']).toMatch(
			/^n8n:exec-1:[0-9a-z]+:verify:0:[0-9a-z]+$/,
		);
		expect(calls[1].headers?.['Idempotency-Key']).toBeUndefined();
	});

	it('gives two different claims different keys within one execution', async () => {
		const responder: Responder = (options) => {
			if (options.url === '/check') {
				return { check_id: 'chk_1', status: 'queued' };
			}
			return {
				check_id: 'chk_1',
				status: 'completed',
				findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'Claim', verdict: 'Accurate' }],
			};
		};
		const a = await runNode({ operation: 'verify', claim: 'Claim A' }, responder);
		const b = await runNode({ operation: 'verify', claim: 'Claim B' }, responder);
		expect(a.calls[0].headers?.['Idempotency-Key']).not.toBe(
			b.calls[0].headers?.['Idempotency-Key'],
		);
	});
});

describe('Lenz node - error handling', () => {
	it('throws NodeOperationError for an unrecognized operation value', async () => {
		const { ctx } = createContext({ operation: 'not_a_real_operation' }, noCall);
		const node = new Lenz();
		// No request was made; this is a configuration problem, not an API
		// one. It used to surface as NodeApiError via the catch's fallback
		// wrapping (#23).
		await expect(node.execute.call(ctx)).rejects.toThrow(NodeOperationError);
	});

	it('routes a failure to an {error} item instead of throwing when continueOnFail is set', async () => {
		const responder: Responder = () => {
			throw new Error('Unauthorized');
		};
		const { output } = await runNode(
			{ operation: 'verify', claim: 'claim' },
			responder,
			/* continueOnFail */ true,
		);
		expect(output[0].json).toEqual({ error: 'Unauthorized' });
	});

	it('carries the wait and typed code on the error output, not just a message', async () => {
		// This is the branch the documented capacity recovery runs on:
		// error output -> Wait node -> back into this node. A Wait node cannot
		// read a number out of a prose string, so retry_after has to be a field.
		const { output } = await runNode(
			{ operation: 'verify', claim: 'claim' },
			() => {
				throw apiError(503, {
					detail: 'Lenz is at capacity right now.',
					code: 'capacity',
					retry_after: 100,
				});
			},
			/* continueOnFail */ true,
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(503);
		expect(json.code).toBe('capacity');
		expect(json.retry_after).toBe(100);
		expect(String(json.error_message)).toContain('at capacity');
		// `error` keeps its original value so existing workflows still read it.
		expect(typeof json.error).toBe('string');
	});

	it('carries the credit numbers on the error output, not only in the prose', async () => {
		// Same reason retry_after is a field. An IF node choosing between "top
		// up and retry" and "escalate, the plan is wrong" needs the shortfall
		// as a number; making it regex error_description is the prose-parsing
		// that failure_class and retryable were added to remove.
		const { output } = await runNode(
			{ operation: 'verify', claim: 'claim' },
			() => {
				throw apiError(402, {
					detail: 'No remaining claim checks.',
					code: 'no_credits',
					credits_remaining: 4,
					cost: 10,
				});
			},
			/* continueOnFail */ true,
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(402);
		expect(json.code).toBe('no_credits');
		expect(json.cost).toBe(10);
		expect(json.credits_remaining).toBe(4);
	});

	it('reports a zero balance instead of dropping it', async () => {
		// The case truthiness would lose, and the one that most needs its own
		// branch: nothing left at all is a plan decision, not a top-up.
		const { output } = await runNode(
			{ operation: 'verify', claim: 'claim' },
			() => {
				throw apiError(402, { detail: 'No credits.', credits_remaining: 0, cost: 10 });
			},
			/* continueOnFail */ true,
		);
		expect((output[0].json as IDataObject).credits_remaining).toBe(0);
	});

	it('omits the credit fields entirely when the body has none', async () => {
		// A 503 body carries no credit numbers; the keys must be absent rather
		// than present-and-undefined, or an IF node on credits_remaining sees a
		// field that is not there.
		const { output } = await runNode(
			{ operation: 'verify', claim: 'claim' },
			() => {
				throw apiError(503, { detail: 'At capacity.', code: 'capacity', retry_after: 30 });
			},
			/* continueOnFail */ true,
		);
		const json = output[0].json as IDataObject;
		expect(json).not.toHaveProperty('cost');
		expect(json).not.toHaveProperty('credits_remaining');
	});
});

describe('Lenz node - capacity (HTTP 503)', () => {
	// Admission control / provider outage: the API refuses the submit with a
	// typed body code and a stated wait. Transient by contract — the node must
	// say so, name the wait, and point at the Wait-node pattern. Explicitly NOT
	// Retry On Fail: 2-5 tries spaced a few seconds apart cannot clear a 90-120s
	// wait, and re-sending the submit that fast is the pile-on the server's
	// jitter exists to prevent.
	function capacityError(body: Record<string, unknown>) {
		return apiError(503, body);
	}

	async function expectCapacityError(body: Record<string, unknown>) {
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, () => {
			throw capacityError(body);
		});
		const node = new Lenz();
		const err = await node.execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		);
		expect(err).toBeInstanceOf(NodeApiError);
		return err as NodeApiError;
	}

	it('names the wait and points at the Wait-node pattern for code: capacity', async () => {
		const err = await expectCapacityError({
			detail: 'Lenz is at capacity right now.',
			code: 'capacity',
			retry_after: 100,
		});
		expect(err.message).toContain('at capacity');
		expect(err.message).toContain('100s');
		expect(err.description).toContain('Wait node');
		expect(err.description).toContain('100 seconds');
		expect(err.description).toContain('Nothing was charged');
		expect(err.httpCode).toBe('503');
	});

	it('does not prescribe Retry On Fail as the remedy', async () => {
		// Max Tries is 2-5 with a short gap between them, so it would burn every
		// try inside the stated wait and fail anyway — while re-submitting each
		// time. If the text mentions it at all, it must be to rule it out.
		const err = await expectCapacityError({
			detail: 'Lenz is at capacity right now.',
			code: 'capacity',
			retry_after: 100,
		});
		const description = String(err.description ?? '');
		if (description.includes('Retry On Fail')) {
			expect(description).toMatch(/not enough|isn't enough|too closely/i);
		}
		expect(err.message).not.toContain('Retry On Fail');
	});

	it('handles code: upstream_unavailable with a default wait when none is stated', async () => {
		const err = await expectCapacityError({
			detail: 'Providers down.',
			code: 'upstream_unavailable',
		});
		expect(err.message).toContain('providers');
		expect(err.message).toContain('90s');
		expect(err.description).toContain('Wait node');
		expect(err.description).toContain('90 seconds');
	});

	it('leaves a plain 503 without a typed code on the generic path', async () => {
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, () => {
			throw apiError(503);
		});
		const node = new Lenz();
		const err = (await node.execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		)) as NodeApiError;
		expect(err).toBeInstanceOf(NodeApiError);
		expect(err.message).not.toContain('Wait node');
		expect(String(err.description ?? '')).not.toContain('Wait node');
		expect(String(err.description ?? '')).not.toContain('Nothing was charged');
	});
});

describe('Lenz node - quota (HTTP 402)', () => {
	const QUOTA_BODY = {
		detail: 'No remaining claim checks.',
		code: 'no_credits',
		upgrade_url: 'https://lenz.io/plans',
		// `remaining` is in the capability's own unit (verifications);
		// `credits_remaining` and `cost` are in credits. Both are on the body.
		remaining: 0,
		credits_remaining: 4,
		cost: 10,
		resets_at: '2026-09-01T00:00:00+00:00',
	};

	// A raw transport error, i.e. what a direct helpers.httpRequest call throws.
	// The status can land on any of several fields there, so the variants are
	// exercised separately — but note this is NOT what reaches the node in
	// production; see `apiError` for that path.
	function rawQuotaError(extra: Record<string, unknown>) {
		return Object.assign(new Error('Request failed with status code 402'), {
			body: QUOTA_BODY,
			...extra,
		});
	}

	async function expectQuotaErrorFrom(thrown: unknown) {
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, () => {
			throw thrown;
		});
		const node = new Lenz();
		const err = await node.execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		);
		expect(err).toBeInstanceOf(NodeApiError);
		return err as NodeApiError;
	}

	it('derives httpCode from the original error rather than nulling it', async () => {
		// The pre-0.2.0 handler re-wrapped every failure as
		// `new NodeApiError(node, { message })`. A bare {message} carries no
		// status, so httpCode was ALWAYS null and the node was structurally
		// blind to 402 vs 403 vs 429 no matter what the server sent.
		const err = await expectQuotaErrorFrom(apiError(402, QUOTA_BODY));
		expect(err.httpCode).toBe('402');
	});

	it('names the billing condition instead of a generic API failure', async () => {
		const err = await expectQuotaErrorFrom(apiError(402, QUOTA_BODY));
		expect(err.message).toContain('No remaining claim checks.');
		expect(err.description).toContain('lenz.io/plans');
		// Must not tell the user to retry — a 402 never clears on retry.
		expect(err.description).toContain('Retrying will not help');
	});

	it('surfaces the reset time when the server states one', async () => {
		const err = await expectQuotaErrorFrom(apiError(402, QUOTA_BODY));
		expect(err.description).toContain('2026-09-01');
	});

	it('quotes the cost beside the balance so the user can size the shortfall', async () => {
		// "4 credits, this needs 10" is one top-up away. "0 credits" is a plan
		// decision. Without both numbers the message cannot tell them apart.
		const err = await expectQuotaErrorFrom(apiError(402, QUOTA_BODY));
		expect(err.description).toContain('costs 10 credits');
		expect(err.description).toContain('you have 4 left');
	});

	it('omits the balance line rather than printing undefined', async () => {
		// Both fields are omitted by the API when unresolvable — never null —
		// so the node must render nothing rather than "costs undefined credits".
		const withoutCredits = { ...QUOTA_BODY };
		delete (withoutCredits as Partial<typeof QUOTA_BODY>).cost;
		delete (withoutCredits as Partial<typeof QUOTA_BODY>).credits_remaining;
		const err = await expectQuotaErrorFrom(apiError(402, withoutCredits));
		expect(err.description).not.toContain('undefined');
		expect(err.description).not.toContain('costs');
		expect(err.description).toContain('Retrying will not help');
	});

	it('says "credit" in the singular for a one-credit call', async () => {
		const err = await expectQuotaErrorFrom(apiError(402, { ...QUOTA_BODY, cost: 1 }));
		expect(err.description).toContain('costs 1 credit and');
	});

	it('recognises the status wherever the transport puts it', async () => {
		for (const shape of [
			{ statusCode: 402 },
			{ status: 402 },
			{ httpCode: '402' },
			{ response: { status: 402 } },
		]) {
			const err = await expectQuotaErrorFrom(rawQuotaError(shape));
			expect(err.message).toContain('No remaining claim checks.');
		}
	});

	it('leaves a non-402 failure on the generic path', async () => {
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, () => {
			throw apiError(403, { detail: 'This report is private.', code: 'private_claim' }, 'Forbidden');
		});
		const node = new Lenz();
		const err = (await node.execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		)) as NodeApiError;
		expect(err).toBeInstanceOf(NodeApiError);
		expect(err.httpCode).toBe('403');
		expect(err.description ?? '').not.toContain('lenz.io/plans');
	});
});

describe('Lenz node - Verify poll resilience', () => {
	// Credits are debited when POST /verify is accepted, so every failure below
	// lands on a claim the caller has ALREADY paid for. These paths had no
	// coverage at all: every other verify test hands back a terminal status on
	// the first poll, so the retry, the multi-poll backoff and the timeout
	// branch were never executed by the suite.
	const sleepMock = sleep as unknown as jest.Mock;

	beforeEach(() => {
		sleepMock.mockClear();
	});

	/** Submit succeeds, then each GET consumes one step of `steps`. */
	function polling(steps: Array<() => unknown>): Responder {
		let idx = 0;
		return (options) => {
			if (options.method === 'POST' && options.url === '/check') {
				return { check_id: 'task_1', status: 'queued' };
			}
			if (options.method === 'GET' && options.url === '/checks/task_1') {
				const step = steps[Math.min(idx, steps.length - 1)];
				idx += 1;
				return step();
			}
			throw new Error(`unexpected request: ${options.method} ${options.url}`);
		};
	}

	const processing = () => ({ status: 'processing' });
	const completed = () => ({
		check_id: 'task_1',
		verifier: 'fact',
		status: 'completed',
		result: 'clean',
		findings: [
			{ index: 0, verifier: 'fact', status: 'completed', statement: 'Some claim', verdict: 'Accurate', confidence: 'high' },
		],
	});

	it('retries a transient 502 mid-poll instead of losing the paid-for task', async () => {
		const { output, calls } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(502, undefined, 'Bad gateway');
				},
				completed,
			]),
		);

		const json = output[0].json as IDataObject;
		expect(json.status).toBe('completed');
		expect(json.passed).toBe(true);
		// the failed poll and the retry that recovered it
		expect(calls.filter((c) => c.method === 'GET').length).toBe(2);
		// And it BACKED OFF between them. Without this the assertion above is
		// satisfied by a hot loop, which would hammer an already-struggling
		// status endpoint for the whole window — the opposite of the point.
		expect(sleepMock.mock.calls[0][0]).toBe(2000);
	});

	it('retries a 429 — the failure a 2s poll cadence is most likely to cause', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(429, { retry_after: 1 }, 'Too many requests');
				},
				completed,
			]),
		);

		expect((output[0].json as IDataObject).status).toBe('completed');
	});

	it('gives a status-less error a bounded retry, then surfaces it instead of faking a timeout', async () => {
		const { output, calls } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw new Error('getaddrinfo ENOTFOUND api.lenz.io');
				},
			]),
			true, // continueOnFail
		);

		const json = output[0].json as IDataObject;
		// The real failure reaches the caller — NOT swallowed into a made-up
		// `status: 'timeout'` claiming the verification is still running.
		// (n8n rewrites a bare network Error into its own connection wording,
		// so assert the shape rather than the original string.)
		expect(json.status).toBeUndefined();
		expect(json.error).toBeDefined();
		expect(json.task_id).toBe('task_1');
		// Bounded: two retries, not the whole Max Wait window.
		expect(calls.filter((c) => c.method === 'GET').length).toBe(3);
	});

	it('does NOT retry a 4xx, and still hands back the task_id', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(404, undefined, 'Not found');
				},
			]),
			true, // continueOnFail
		);

		const json = output[0].json as IDataObject;
		expect(json.error).toBeDefined();
		// The point of the issue: the receipt survives the failure.
		expect(json.task_id).toBe('task_1');
	});

	it('puts the task_id in the thrown error too, for workflows with no error output', async () => {
		const err = (await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(404, undefined, 'Not found');
				},
			]),
		).then(
			() => {
				throw new Error('expected the node to throw');
			},
			(e: unknown) => e,
		)) as NodeApiError;
		expect(err.description ?? '').toContain('task_1');
	});

	it('walks the documented backoff across several polls', async () => {
		await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([processing, processing, processing, completed]),
		);

		const waits = sleepMock.mock.calls.map((c) => c[0]);
		expect(waits.slice(0, 3)).toEqual([2000, 4000, 8000]);
	});

	// `sleep` is mocked instant but the deadline reads the real clock, so a
	// genuine give-up would spin on wall-clock time (an in-range Max Wait of 10
	// spins for ten seconds; a bigger one exhausts the heap). Driving Date.now
	// makes the deadline paths testable and deterministic instead.
	function fakeClock(stepMs = 1000) {
		let t = 1_000_000;
		return jest.spyOn(Date, 'now').mockImplementation(() => {
			t += stepMs;
			return t;
		});
	}

	function pollCount(calls: IHttpRequestOptions[]) {
		return calls.filter((c) => c.method === 'GET').length;
	}

	it('gives up at Max Wait with a timeout that names the task and defines passed', async () => {
		const clock = fakeClock();
		try {
			const { output, calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([processing]),
			);

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('timeout');
			expect(json.task_id).toBe('task_1');
			// Present and null, so the key shows up in n8n's output schema.
			// NOTE: null is still falsy — an IF on `passed` alone routes a
			// timeout down the false arm regardless. Checking `status` first is
			// the real fix, which is why the README pattern leads with it.
			expect(json).toHaveProperty('passed', null);
			// Grounded in what was actually seen, so the message can't claim
			// knowledge the node never had.
			expect(json).toHaveProperty('last_status', 'processing');
			// It really polled and really ran out of time — the old version of
			// this test passed a zero deadline and never entered the loop.
			expect(pollCount(calls)).toBeGreaterThan(0);
		} finally {
			clock.mockRestore();
		}
	});

	it('polls for longer when Max Wait is raised, so the parameter is load-bearing', async () => {
		const shortClock = fakeClock();
		let shortPolls: number;
		try {
			const { calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([processing]),
			);
			shortPolls = pollCount(calls);
		} finally {
			shortClock.mockRestore();
		}

		const longClock = fakeClock();
		let longPolls: number;
		try {
			const { calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 120 },
				polling([processing]),
			);
			longPolls = pollCount(calls);
		} finally {
			longClock.mockRestore();
		}

		expect(longPolls).toBeGreaterThan(shortPolls);
	});

	it('refuses a non-numeric Max Wait instead of timing out on a claim it never polled', async () => {
		const err = (await runNode(
			{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 'two minutes' },
			polling([processing]),
		).then(
			() => {
				throw new Error('expected the node to throw');
			},
			(e: unknown) => e,
		)) as Error;
		expect(err.message).toContain('Max Wait');
	});

	it('never reports one item’s task_id on another item’s error', async () => {
		let submits = 0;
		const responder: Responder = (options) => {
			if (options.method === 'POST' && options.url === '/check') {
				submits += 1;
				// The second item fails at submit, so it was never charged and
				// must carry no receipt — a task id on an error that says the
				// caller paid is worse than no id at all.
				if (submits === 2) {
					throw apiError(400, undefined, 'Bad request');
				}
				return { check_id: 'task_1', status: 'queued' };
			}
			return completed();
		};

		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			responder,
			true, // continueOnFail
			2, // itemCount
		);

		expect((output[0].json as IDataObject).status).toBe('completed');
		const second = output[1].json as IDataObject;
		expect(second.error).toBeDefined();
		expect(second.task_id).toBeUndefined();
	});

	it('rejects a non-numeric Max Wait BEFORE the claim is submitted and charged', async () => {
		const { ctx, calls } = createContext(
			{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 'two minutes' },
			polling([processing]),
		);

		await expect(new Lenz().execute.call(ctx)).rejects.toBeInstanceOf(NodeOperationError);

		// The whole point. Validated at the point of USE, this check sat after
		// POST /verify: the claim was charged, then a bad expression threw, and
		// the NodeOperationError rethrow built a fresh error that dropped the
		// task_id — recreating the exact lost-verification bug the rest of this
		// block exists to prevent. A pure parameter read has no business
		// running after the money is spent.
		expect(calls.filter((c) => c.method === 'POST' && c.url === '/check')).toHaveLength(0);
	});

	it('counts unclassifiable blips consecutively, not across the whole window', async () => {
		const blip = () => {
			throw new Error('socket hang up');
		};

		const { output, calls } = await runNode(
			{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 900 },
			// Three blips, each RECOVERED by a healthy poll before the next one.
			// Cumulatively that is past the budget of 2; consecutively it never
			// exceeds 1, and the verification is demonstrably alive throughout.
			// Left cumulative, this killed a healthy task on the third hiccup
			// with ~890s of the window unspent.
			polling([blip, processing, blip, processing, blip, processing, completed]),
		);

		expect((output[0].json as IDataObject).status).toBe('completed');
		expect(pollCount(calls)).toBe(7);
	});

	it('names the poll failure the window ended on instead of implying the task was seen', async () => {
		const clock = fakeClock();
		try {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([
					() => {
						throw apiError(500, undefined, 'Internal server error');
					},
				]),
			);

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('timeout');
			// Never once reached the status endpoint, and says so.
			expect(json.last_status).toBeNull();
			// Before this, a window spent entirely on 500s came back as an
			// ordinary timeout on the SUCCESS path: the workflow's error branch
			// never fired, and nothing anywhere recorded that every read failed.
			// Retrying was right; discarding what was retried was not.
			expect(json.last_error_status).toBe(500);
			expect(typeof json.last_error).toBe('string');
			expect(String(json.last_error).length).toBeGreaterThan(0);
			expect(String(json.message)).toContain('last attempt');
		} finally {
			clock.mockRestore();
		}
	});

	it('clears the recorded poll error once a poll gets through', async () => {
		const clock = fakeClock();
		try {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([
					() => {
						throw apiError(503, { code: 'capacity' }, 'Service unavailable');
					},
					processing,
				]),
			);

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('timeout');
			// The 503 was recovered, so reporting it as the reason the window
			// ended would be as misleading as omitting it when it was.
			expect(json.last_error).toBeNull();
			expect(json.last_status).toBe('processing');
		} finally {
			clock.mockRestore();
		}
	});

	it('waits the reopening time a 429 states rather than its own cadence', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(429, { retry_after: 30 }, 'Too many requests');
				},
				completed,
			]),
		);

		expect((output[0].json as IDataObject).status).toBe('completed');
		// 30s as stated, not the ladder's opening 2s. Returning on our own
		// cadence is what tripped the limiter, so it just trips it again and
		// burns the window on retries that cannot succeed.
		expect(sleepMock.mock.calls[0][0]).toBe(30000);
	});

	it('reads the rate-limit body’s own spelling of the wait', async () => {
		// The 429 daily-cap body states `retry_after`, which the node reads under
		// its own name, `reset_in_seconds`. Seconds, and honoured.
		await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(
						429,
						{ code: 'extract_daily_limit', retry_after: 45 },
						'Too many requests',
					);
				},
				completed,
			]),
		);

		expect(sleepMock.mock.calls[0][0]).toBe(45000);
	});

	it('falls back to the ladder when a 429 states no wait, rather than not waiting', async () => {
		await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => {
					throw apiError(429, { code: 'extract_daily_limit' }, 'Too many requests');
				},
				completed,
			]),
		);

		expect(sleepMock.mock.calls[0][0]).toBe(2000);
	});

	it('waits the poll_after_seconds a processing response states', async () => {
		await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			polling([
				() => ({
					status: 'processing',
					progress: { step: 'research', index: 2, total: 5, poll_after_seconds: 15 },
				}),
				completed,
			]),
		);

		// The server knows which stage it is in and how long it runs; the
		// 2/4/8s ladder does not. 15s as stated, not the ladder's opening 2s.
		expect(sleepMock.mock.calls[0][0]).toBe(15000);
	});

	it('keeps its own cadence when poll_after_seconds is out of range', async () => {
		// Per the API's own guidance: out-of-range is absent. 0 would be a hot
		// loop, an hour would outrun Max Wait, and a string is nothing at all.
		for (const bad of [0, -5, 3600, 'soon', null]) {
			sleepMock.mockClear();
			await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				polling([
					() => ({ status: 'processing', progress: { step: 'research', poll_after_seconds: bad } }),
					completed,
				]),
			);
			expect(sleepMock.mock.calls[0][0]).toBe(2000);
		}
	});

	// Like fakeClock, but the mocked sleep ADVANCES it by the slept amount, so a
	// clamped sleep really does spend the rest of the window. fakeClock steps a
	// fixed 1s per read whatever was slept, which cannot tell "slept 60s then
	// read once more" from "read ten times" — and that is the difference under
	// test here.
	function sleepingClock(readCostMs = 100) {
		let t = 1_000_000;
		const nowSpy = jest.spyOn(Date, 'now').mockImplementation(() => {
			t += readCostMs;
			return t;
		});
		sleepMock.mockImplementation(async (ms: number) => {
			t += ms;
		});
		return {
			restore() {
				nowSpy.mockRestore();
				sleepMock.mockImplementation(async () => {});
			},
		};
	}

	it('clamps a stated poll wait to what is left of Max Wait, then reads once more', async () => {
		const clock = sleepingClock();
		try {
			const { output, calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([
					() => ({ status: 'processing', progress: { step: 'research', poll_after_seconds: 60 } }),
				]),
			);
			// 60s stated, but only ~10s of window: the sleep is the remainder,
			// never the full 60.
			expect(sleepMock.mock.calls[0][0]).toBeLessThanOrEqual(10000);
			expect((output[0].json as IDataObject).status).toBe('timeout');
			// And every sleep is FOLLOWED by a read — including the last one.
			// Under the old `while (Date.now() < deadline)` the final sleep was
			// followed by the loop exiting, so polls equalled sleeps and a
			// verdict that arrived during that sleep was never looked at. Now
			// waitForNextPoll declines to sleep once the window is spent, so
			// the loop ends on a read, not a wait: polls = sleeps + 1.
			expect(pollCount(calls)).toBe(sleepMock.mock.calls.length + 1);
			// And because sleepingClock moves by the slept amount, that is
			// concretely one read, one clamped sleep that spends the window,
			// one final read. This is the assertion that pins the fix — under
			// the old loop it is 1.
			expect(pollCount(calls)).toBe(2);
		} finally {
			clock.restore();
		}
	});

	it('still finds a verdict that arrived during the final clamped sleep', async () => {
		const clock = sleepingClock();
		try {
			const { output, calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 10 },
				polling([
					() => ({ status: 'processing', progress: { step: 'research', poll_after_seconds: 60 } }),
					completed,
				]),
			);
			// The whole point of the final read. Without it this run was one
			// poll then `timeout`, telling the user credits were spent and to
			// come back later — for a verdict that was sitting there before
			// the window closed. Under the ladder the same task was found.
			expect((output[0].json as IDataObject).status).toBe('completed');
			expect(pollCount(calls)).toBe(2);
		} finally {
			clock.restore();
		}
	});

	// A real run: the node returned `timeout` at 120s, the
	// verification finished in Lenz with a verdict, the credits were taken, and
	// the workflow never got the result. Lenz measures a standard-depth run —
	// this node's default depth — at about 90s median with the tail past 120s.
	//
	// Twenty `processing` reads on the 2/4/8s ladder is about 150s of sleeping,
	// then the verdict: the slow-but-healthy tail #889 describes.
	const finishesAt150s = () =>
		polling([...Array.from({ length: 20 }, () => processing), completed]);

	it('waits long enough by default for a standard run that outlasts 120s', async () => {
		const clock = sleepingClock();
		try {
			// No maxWaitSeconds at all — the case that matters, because n8n
			// does not save a parameter left at its default, so this is every
			// Verify node nobody tuned.
			const { output } = await runNode({ operation: 'verify', claim: 'Some claim' }, finishesAt150s());
			expect((output[0].json as IDataObject).status).toBe('completed');
		} finally {
			clock.restore();
		}
	});

	it('still returns timeout when a run genuinely outlasts an explicit Max Wait', async () => {
		// The mirror of the test above, so it cannot pass by never timing out:
		// the same 150s run against an explicit 120s ceiling gives up.
		const clock = sleepingClock();
		try {
			const { output } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 120 },
				finishesAt150s(),
			);
			expect((output[0].json as IDataObject).status).toBe('timeout');
		} finally {
			clock.restore();
		}
	});

	it('returns a fast verification as soon as it finishes, whatever the ceiling', async () => {
		// Max Wait is a ceiling, not a delay. Raising the default must not make
		// an ordinary run any slower — the reason raising it was safe to ship
		// to existing workflows.
		const clock = sleepingClock();
		try {
			const { output, calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				polling([processing, completed]),
			);
			expect((output[0].json as IDataObject).status).toBe('completed');
			expect(pollCount(calls)).toBe(2);
			const slept = sleepMock.mock.calls.reduce((sum, [ms]) => sum + (ms as number), 0);
			expect(slept).toBe(2000);
		} finally {
			clock.restore();
		}
	});

	// A poll 429 carrying a daily-cap reset. The status endpoint can answer with
	// the same limiter body the /extract cap uses, and its wait there runs to
	// hours. The loop honours a stated 429 wait so as not to re-trip a
	// limiter on its own 2/4/8s ladder — but uncapped, "honour" meant sleeping
	// the whole remaining Max Wait in one go on a verification already charged.
	const dailyCapPoll = () => {
		throw apiError(429, { detail: 'Rate limited.', code: 'extract_daily_limit', retry_after: 32400 });
	};

	it('caps a stated poll 429 wait instead of sleeping away the window', async () => {
		const clock = sleepingClock();
		try {
			await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 900 },
				polling([dailyCapPoll, completed]),
			);
			// 60s, not ~900s. Uncapped, this sleep was min(32400s, remaining),
			// i.e. the entire Max Wait: a verdict ready a minute in was not seen
			// for fifteen.
			expect(sleepMock.mock.calls[0][0]).toBe(60000);
		} finally {
			clock.restore();
		}
	});

	it('keeps polling through a persistent 429 and still finds the verdict', async () => {
		const clock = sleepingClock();
		try {
			const { output, calls } = await runNode(
				{ operation: 'verify', claim: 'Some claim', maxWaitSeconds: 900 },
				polling([dailyCapPoll, dailyCapPoll, dailyCapPoll, completed]),
			);
			// The sharper failure. Uncapped, the first 429 slept the whole window,
			// the single final read landed on the SECOND 429, the deadline was
			// spent, and the result was `timeout` — telling the caller to fetch
			// later a verdict the node could have returned. Capped, it reads
			// every minute and gets there.
			expect((output[0].json as IDataObject).status).toBe('completed');
			expect(pollCount(calls)).toBe(4);
		} finally {
			clock.restore();
		}
	});
});

describe('Lenz node - Max Wait default', () => {
	const maxWait = () => new Lenz().description.properties.find((p) => p.name === 'maxWaitSeconds');

	it('defaults to 300 seconds', () => {
		expect(maxWait()?.default).toBe(300);
	});

	it('agrees with the fallback the node applies', () => {
		// Two copies of one number — the field's default must be a literal for
		// n8n's lint, and execute() falls back to POLL_TIMEOUT_MS. If they
		// drift, the UI promises one wait and the node applies another, and
		// only one of the two paths would ever be tested.
		expect(maxWait()?.default).toBe(POLL_TIMEOUT_MS / 1000);
	});

	it('sits inside the range the field advertises', () => {
		const opts = maxWait()?.typeOptions as { minValue: number; maxValue: number };
		expect(maxWait()?.default).toBeGreaterThanOrEqual(opts.minValue);
		expect(maxWait()?.default).toBeLessThanOrEqual(opts.maxValue);
	});
});

describe('Lenz node - rate limit (HTTP 429)', () => {
	// The /extract daily cap, and any other rate limit. Extract Claims is free
	// and capped per account per day, so this is the refusal a busy workflow
	// meets most — and the one the node had no typed handling for at all: it
	// arrived as n8n's stock "Request failed with status code 429", and the
	// error output carried no `retry_after`, because the branch read
	// `body.retry_after` and a 429 states `reset_in_seconds` instead.
	//
	// The real body shape, per the API: { detail, code, limit, retry_after,
	// upgrade_url }; the node reads the wait under its own name,
	// `reset_in_seconds`, and hands it on as `retry_after` or
	// `resets_in_seconds`.
	const dailyCap = {
		detail: 'Daily extract cap reached.',
		code: 'extract_daily_limit',
		limit: 1000,
		retry_after: 32400,
		upgrade_url: 'https://lenz.io/plans',
	};

	const burst = {
		detail: 'Too many requests.',
		code: 'extract_daily_limit',
		limit: 60,
		retry_after: 45,
	};

	async function expectRateLimitError(body: Record<string, unknown>) {
		const { ctx } = createContext({ operation: 'extract', text: 'Some text' }, () => {
			throw apiError(429, body);
		});
		const err = await new Lenz().execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		);
		expect(err).toBeInstanceOf(NodeApiError);
		return err as NodeApiError;
	}

	it('names the cap, the reset and that nothing was charged', async () => {
		const err = await expectRateLimitError(dailyCap);
		expect(err.message).toContain('Daily extract cap reached');
		expect(err.description).toContain('Nothing was charged');
		expect(err.description).toContain('1000');
		expect(err.httpCode).toBe('429');
		// Not n8n's stock wording, which named none of the above.
		expect(err.message).not.toContain('Request failed with status code');
	});

	it('reports a long reset in hours, not five digits of seconds', async () => {
		const err = await expectRateLimitError(dailyCap);
		// 32400s is 9 hours. Nobody reads that as a number of seconds.
		expect(err.message).toContain('9 hours');
		expect(err.message).not.toContain('32400');
	});

	it('does NOT prescribe a Wait node for a reset that lasts most of a day', async () => {
		// The 503 advice copied verbatim would park an execution until
		// midnight UTC, which is worse than failing.
		const err = await expectRateLimitError(dailyCap);
		// Asserted on what the advice tells the user to DO, not on a phrase.
		// The earlier wording claimed a Wait node "holds the execution open",
		// which overstated n8n's internals — it offloads long waits — so the
		// reason changed while the advice did not.
		expect(err.description).toContain('too long to wait inside a workflow');
		expect(err.description).toContain('Re-run the workflow after the reset');
		expect(err.description).toContain('https://lenz.io/plans');
		// And it must not send them to the Wait-node loop.
		expect(err.description).not.toContain('Wait node set');
	});

	it('DOES prescribe the Wait-node loop for a short burst limit', async () => {
		const err = await expectRateLimitError(burst);
		expect(err.message).toContain('45s');
		expect(err.description).toContain('Wait node');
		expect(err.description).toContain('retry_after');
	});

	it('carries retry_after on the error output, read from the body\'s wait', async () => {
		// The headline bug: the documented Wait-node recovery fed the Wait node
		// `undefined`, because the error output only ever read `retry_after`.
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => {
				throw apiError(429, burst);
			},
			true, // continueOnFail
		);

		const json = output[0].json as IDataObject;
		expect(json.retry_after).toBe(45);
		expect(json.status_code).toBe(429);
		expect(json.code).toBe('extract_daily_limit');
		expect(json.error_message).toContain('Too many requests');
		expect(json.error_description).toContain('Nothing was charged');
	});

	it('still carries the 503 spelling, so capacity refusals are unaffected', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'A claim' },
			() => {
				throw apiError(503, { code: 'capacity', retry_after: 90 });
			},
			true, // continueOnFail
		);
		expect((output[0].json as IDataObject).retry_after).toBe(90);
	});

	it('omits retry_after when the body states no wait, rather than inventing one', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => {
				throw apiError(429, { detail: 'Slow down.', code: 'extract_daily_limit' });
			},
			true, // continueOnFail
		);
		const json = output[0].json as IDataObject;
		expect(json).not.toHaveProperty('retry_after');
		// A Wait node reading an absent key gets nothing, which is honest; a
		// fabricated 0 would loop instantly and re-trip the limiter.
		expect(json.error_description).toContain('Retry later');
	});


	it('does NOT put a day-long cap reset in retry_after, so old workflows still fail fast', async () => {
		// The regression this split exists to prevent. A workflow already wired
		// to the documented pattern (error output -> Wait `{{ $json.retry_after }}`
		// -> loop) got `undefined` here before 429 handling existed, and failed
		// fast. Emitting 32400 would have made it park for nine hours with no
		// warning and nothing to branch on — and docs cannot reach a workflow
		// already saved on someone's instance.
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => {
				throw apiError(429, dailyCap);
			},
			true, // continueOnFail
		);

		const json = output[0].json as IDataObject;
		expect(json).not.toHaveProperty('retry_after');
		expect(json.resets_in_seconds).toBe(32400);
	});

	it('does not blame the user plan for a 429 that never reached Lenz', async () => {
		// A CDN, WAF or egress throttle answers 429 with no JSON body. Reporting
		// that as "raise your Lenz cap", with a billing link, names the wrong
		// cause and sells a fix for a problem they do not have.
		const err = await expectRateLimitError({});
		expect(err.message).toContain('before it reached Lenz');
		expect(err.description).not.toContain('stated limit');
		// The half that used to slip through: the headline said "never
		// reached Lenz" and the description still ended "raise the cap:
		// https://lenz.io/plans". A plan change cannot lift a CDN's limit.
		expect(err.description).not.toContain('raise the cap');
		expect(err.description).not.toContain('lenz.io/plans');
		expect(err.description).toContain("not Lenz's own");
		expect(err.httpCode).toBe('429');
	});

	it('still offers the upgrade path for a Lenz limit that states no wait', async () => {
		// The mirror, so the gate above cannot pass by never offering it.
		const err = await expectRateLimitError({ detail: 'Slow down.', code: 'extract_daily_limit' });
		expect(err.description).toContain('raise the cap');
	});

	it('names the Wait unit, because the Wait node defaults to hours', async () => {
		// n8n's Wait node ships with Wait Unit = Hours. Advice that says only
		// "set it to {{ $json.retry_after }}" turns a 45-second limit into a
		// 45-hour wait for anyone who leaves the unit alone.
		const err = await expectRateLimitError({
			detail: 'Too many requests.',
			code: 'extract_daily_limit',
			retry_after: 45,
		});
		expect(err.description).toContain('Wait Unit set to Seconds');
		expect(err.description).toContain('defaults to Hours');
	});

	it('names the Wait unit on a capacity 503 too', async () => {
		const { ctx } = createContext({ operation: 'verify', claim: 'claim' }, () => {
			throw apiError(503, { code: 'capacity', retry_after: 90 });
		});
		const err = (await new Lenz().execute.call(ctx).then(
			() => null,
			(e: unknown) => e,
		)) as NodeApiError;
		expect(err.description).toContain('Wait Unit: Seconds');
		expect(err.description).toContain('90 seconds');
	});

	it('does not contradict itself on a Lenz 429 that lacks a code', async () => {
		// Keyed on `code` alone, this read as foreign: Lenz's own text as the
		// headline, then "This limit is not Lenz's own" underneath it.
		const err = await expectRateLimitError({ detail: 'Slow down.' });
		expect(err.message).toContain('Slow down.');
		expect(err.description).not.toContain("not Lenz's own");
		expect(err.description).toContain('raise the cap');
	});

	it('states the real duration of a long reset rather than "hours"', async () => {
		// A ten-minute burst limit is over the Wait-node threshold, and used to
		// be told the execution "stays pending for hours".
		const err = await expectRateLimitError({
			detail: 'Too many requests.',
			code: 'extract_daily_limit',
			retry_after: 600,
		});
		expect(err.description).toContain('~10 minutes');
		expect(err.description).not.toContain('hours');
	});

	it('carries limit and upgrade_url only for a Lenz rate limit', async () => {
		// Not from any body that happens to hold the key — a proxy 429, or an
		// unrelated error with a numeric `limit`, is not Lenz's limit.
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => {
				throw apiError(400, { detail: 'Bad input.', limit: 50, upgrade_url: 'https://x.test' });
			},
			true, // continueOnFail
		);
		const json = output[0].json as IDataObject;
		expect(json).not.toHaveProperty('limit');
		expect(json).not.toHaveProperty('upgrade_url');
	});

	it('carries upgrade_url on an out-of-credits 402, where topping up is the fix', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'A claim' },
			() => {
				throw apiError(402, {
					detail: 'No credits.',
					cost: 10,
					credits_remaining: 0,
					upgrade_url: 'https://lenz.io/plans',
				});
			},
			true, // continueOnFail
		);
		expect((output[0].json as IDataObject).upgrade_url).toBe('https://lenz.io/plans');
	});

	it('keeps retry_after on a long 503 — only a 429 is split', async () => {
		// A 503 always emitted retry_after, and its own message says to set a
		// Wait node to it. Splitting it at 300s like a cap reset handed that
		// documented Wait node `undefined`.
		const { output } = await runNode(
			{ operation: 'verify', claim: 'A claim' },
			() => {
				throw apiError(503, { code: 'capacity', retry_after: 400 });
			},
			true, // continueOnFail
		);
		const json = output[0].json as IDataObject;
		expect(json.retry_after).toBe(400);
		expect(json).not.toHaveProperty('resets_in_seconds');
	});

	it('does not render an empty detail as a bare full stop', async () => {
		const err = await expectRateLimitError({
			detail: '',
			code: 'extract_daily_limit',
			retry_after: 45,
		});
		expect(err.message).not.toContain('Lenz: .');
		expect(err.message).toContain('Rate limit reached');
	});

	it('carries limit and upgrade_url so a workflow can tell which cap it hit', async () => {
		// Without these, a 45-second burst limit and a nine-hour daily cap are
		// indistinguishable on the wire: same status_code, same code, and a
		// retry_after differing only in magnitude. The judgement about which is
		// which stays the caller's — branch on `retry_after > 300` — but the
		// facts the API stated should not be locked inside English prose.
		const { output } = await runNode(
			{ operation: 'extract', text: 'Some text' },
			() => {
				throw apiError(429, dailyCap);
			},
			true, // continueOnFail
		);

		const json = output[0].json as IDataObject;
		expect(json.limit).toBe(1000);
		expect(json.upgrade_url).toBe('https://lenz.io/plans');
		expect(json.resets_in_seconds).toBe(32400);
	});

	it('does not run two sentences together when detail lacks punctuation', async () => {
		// `detail` is free text. "Rate limit exceeded" with no full stop used to
		// render as "Lenz: Rate limit exceeded Resets in ~9 hours."
		const err = await expectRateLimitError({
			detail: 'Rate limit exceeded',
			code: 'extract_daily_limit',
			retry_after: 32400,
		});
		expect(err.message).toContain('Rate limit exceeded. Resets in');
		expect(err.message).not.toContain('exceeded Resets');
	});

	it('does not double the full stop when detail already has one', async () => {
		const err = await expectRateLimitError(burst);
		expect(err.message).not.toContain('..');
	});

	it('leaves a 402 without a retry_after, since topping up is not a wait', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'A claim' },
			() => {
				throw apiError(402, { detail: 'No credits.', cost: 10, credits_remaining: 4 });
			},
			true, // continueOnFail
		);
		const json = output[0].json as IDataObject;
		expect(json).not.toHaveProperty('retry_after');
		expect(json.cost).toBe(10);
		expect(json.credits_remaining).toBe(4);
	});
});

describe('Lenz node - Authentication', () => {
	const usage: Responder = (options) => {
		expect(options.url).toBe('/me/usage');
		return { credits: { remaining: 10 } };
	};

	it.each([
		['apiKey', 'lenzApi'],
		['oAuth2', 'lenzOAuth2Api'],
	])('authentication %s sends through the %s credential', async (authentication, credential) => {
		const { httpMock } = await runNode({ operation: 'usage', authentication }, usage);
		expect(httpMock).toHaveBeenCalled();
		for (const call of httpMock.mock.calls) expect(call[0]).toBe(credential);
	});

	it.each([
		[1, 'lenzApi'],
		[1.1, 'lenzApi'],
		[1.2, 'lenzOAuth2Api'],
		[1.3, 'lenzOAuth2Api'],
		[1.4, 'lenzOAuth2Api'],
	])('a version %s node that never saved authentication uses %s', async (typeVersion, credential) => {
		const { httpMock } = await runNode({ operation: 'usage' }, usage, false, 1, { typeVersion });
		expect(httpMock.mock.calls[0][0]).toBe(credential);
	});

	describe('Get Webhook Secret', () => {
		it('fetches the OAuth connection secret', async () => {
			const responder: Responder = (options) => {
				expect(options.method).toBe('GET');
				expect(options.url).toBe('/me/webhook-secret');
				return { webhook_secret: 'whsec_abc' };
			};
			const { output, httpMock } = await runNode(
				{ operation: 'webhookSecret', authentication: 'oAuth2' },
				responder,
			);
			expect(httpMock.mock.calls[0][0]).toBe('lenzOAuth2Api');
			expect(output[0].json).toEqual({ webhook_secret: 'whsec_abc' });
		});

		it('points an API key to the credentials page instead of calling the API', async () => {
			const ctx = createContext({ operation: 'webhookSecret', authentication: 'apiKey' }, noCall);
			await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/lenz\.io\/api-credentials/);
			expect(ctx.httpMock).not.toHaveBeenCalled();
		});
	});

	// n8n does not save a parameter left at its default, so what an existing
	// node uses is the default of the copy shown at ITS version.
	// Matched the way n8n's credential window matches it: a plain `includes`
	// on a literal version list. A `_cnd` range there matches nothing, and the
	// API key / OAuth chooser disappears from the credential window.
	const authenticationDefaultAt = (version: number) => {
		const shown = new Lenz().description.properties.filter(
			(p) =>
				p.name === 'authentication' &&
				(p.displayOptions?.show?.['@version'] as unknown[]).includes(version),
		);
		expect(shown).toHaveLength(1);
		return shown[0].default;
	};

	it('lists every node version under exactly one authentication copy', () => {
		const versions = new Lenz().description.version as number[];
		for (const version of versions) authenticationDefaultAt(version);
	});

	it.each([
		[1, 'apiKey'],
		[1.1, 'apiKey'],
		[1.2, 'oAuth2'],
		[1.3, 'oAuth2'],
		[1.4, 'oAuth2'],
		[2, 'oAuth2'],
	])('version %s defaults to %s', (version, expected) => {
		expect(authenticationDefaultAt(version)).toBe(expected);
	});

	it('a new node is created at the version that defaults to OAuth', () => {
		const versions = new Lenz().description.version as number[];
		expect(Math.max(...versions)).toBe(2);
	});

	it('offers each credential only under its own authentication value', () => {
		expect(new Lenz().description.credentials).toEqual([
			{ name: 'lenzApi', required: true, displayOptions: { show: { authentication: ['apiKey'] } } },
			{ name: 'lenzOAuth2Api', required: true, displayOptions: { show: { authentication: ['oAuth2'] } } },
		]);
	});
});

describe('Lenz node - Review', () => {
	const completedReview = (outcome: string): IDataObject => ({
		review_id: 'rev_1',
		status: 'completed',
		result: outcome,
		outcome,
		poll_after_seconds: null,
		findings: outcome === 'clean' ? [] : [{ index: 0, verifier: 'fact', statement: 'A', status: 'completed', verdict: 'Inaccurate', triage: 'fix' }],
		warnings: [],
		unchecked: [],
		credits: { charged: 12 },
	});

	it('submits the draft with canonical top-level max_checks and suggest_edits (never escalate), polls, and adds passed', async () => {
		let polls = 0;
		const { output, calls } = await runNode(
			{
				operation: 'reviewDraft',
				draft: '  The Eiffel Tower opened in 1887.  ',
				language: 'en',
				visibility: 'unlisted',
				reviewOptions: { maxVerifications: 2, depth: 'low', suggestEdits: true },
			},
			(options) => {
				if (options.method === 'POST') {
					expect(options.url).toBe('/review');
					return { review_id: 'rev_1', status: 'queued' };
				}
				expect(options.url).toBe('/reviews/rev_1');
				polls += 1;
				return polls < 2
					? { review_id: 'rev_1', status: 'assessing', poll_after_seconds: 3 }
					: completedReview('issues_found');
			},
		);
		expect(calls[0].body).toEqual({
			text: 'The Eiffel Tower opened in 1887.',
			language: 'en',
			visibility: 'unlisted',
			max_checks: 30,
			suggest_edits: true,
		});
		// Billable submit carries an Idempotency-Key, so an n8n retry cannot pay twice.
		expect((calls[0].headers as IDataObject)['Idempotency-Key']).toEqual(expect.any(String));
		const json = output[0].json as IDataObject;
		expect(json.passed).toBe(false);
		expect(json.result).toBe('issues_found');
		expect(json.review_id).toBe('rev_1');
		expect(json.credits).toEqual({ charged: 12 });
	});

	it('submits supplied_sources from additionalFields', async () => {
		let submitBody: IDataObject | undefined;
		await runNode(
			{
				operation: 'reviewDraft',
				draft: 'A review draft.',
				additionalFields: {
					supplied_sources: {
						sources: [
							{
								text: 'Context document for review',
								title: 'Brief',
								url: 'https://brief.example',
							},
						],
					},
				},
			},
			(options) => {
				if (options.method === 'POST') {
					submitBody = options.body as IDataObject;
					return { review_id: 'rev_1', status: 'queued' };
				}
				return completedReview('clean');
			},
		);
		expect(submitBody?.supplied_sources).toEqual([
			{
				text: 'Context document for review',
				title: 'Brief',
				url: 'https://brief.example',
			},
		]);
	});

	describe('reviewOptions.context', () => {
		const acceptReview: Responder = (options) =>
			options.method === 'POST' ? { review_id: 'rev_ctx', status: 'queued' } : completedReview('clean');

		it('trims and attaches context to POST /review and differentiates Idempotency-Key', async () => {
			const withoutCtx = await runNode(
				{ operation: 'reviewDraft', draft: 'Revenue grew 12%.', waitForCompletion: false },
				acceptReview,
			);
			const withCtxA = await runNode(
				{
					operation: 'reviewDraft',
					draft: 'Revenue grew 12%.',
					waitForCompletion: false,
					reviewOptions: { context: '  Acme Corp Q4 2025 Report  ' },
				},
				acceptReview,
			);
			const withCtxB = await runNode(
				{
					operation: 'reviewDraft',
					draft: 'Revenue grew 12%.',
					waitForCompletion: false,
					reviewOptions: { context: 'Beta Corp Q4 2025 Report' },
				},
				acceptReview,
			);

			expect(withoutCtx.calls[0].body).not.toHaveProperty('context');
			expect((withCtxA.calls[0].body as IDataObject).context).toBe('Acme Corp Q4 2025 Report');
			expect((withCtxB.calls[0].body as IDataObject).context).toBe('Beta Corp Q4 2025 Report');

			const keyNone = (withoutCtx.calls[0].headers as IDataObject)['Idempotency-Key'];
			const keyA = (withCtxA.calls[0].headers as IDataObject)['Idempotency-Key'];
			const keyB = (withCtxB.calls[0].headers as IDataObject)['Idempotency-Key'];
			expect(keyA).not.toBe(keyNone);
			expect(keyB).not.toBe(keyA);
		});

		it.each([undefined, '', '   \n\t  ', null])(
			'omits context when blank or absent (%p) and preserves Idempotency-Key',
			async (context) => {
				const baseline = await runNode(
					{ operation: 'reviewDraft', draft: 'Revenue grew 12%.', waitForCompletion: false },
					acceptReview,
				);
				const run = await runNode(
					{
						operation: 'reviewDraft',
						draft: 'Revenue grew 12%.',
						waitForCompletion: false,
						reviewOptions: context === undefined ? {} : { context },
					},
					acceptReview,
				);

				expect(run.calls[0].body).not.toHaveProperty('context');
				expect((run.calls[0].headers as IDataObject)['Idempotency-Key']).toBe(
					(baseline.calls[0].headers as IDataObject)['Idempotency-Key'],
				);
			},
		);

		it('accepts exactly 1,500 Unicode code points (including astral emoji)', async () => {
			const exactEmoji = '😀'.repeat(1500);
			expect(exactEmoji.length).toBe(3000);
			const { calls } = await runNode(
				{
					operation: 'reviewDraft',
					draft: 'It launched last year.',
					waitForCompletion: false,
					reviewOptions: { context: ` ${exactEmoji} ` },
				},
				acceptReview,
			);
			expect((calls[0].body as IDataObject).context).toBe(exactEmoji);
		});

		it.each([
			['ASCII 1,501 chars', 'a'.repeat(1501), '1501'],
			['emoji 1,501 code points', '😀'.repeat(1501), '1501'],
		])('rejects context exceeding 1,500 code points (%s) before calling the API', async (_label, context, count) => {
			const ctx = createContext(
				{ operation: 'reviewDraft', draft: 'It launched last year.', reviewOptions: { context } },
				noCall,
			);
			await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(
				new RegExp(`Context can be at most 1500 characters, got ${count}`),
			);
			expect(ctx.httpMock).not.toHaveBeenCalled();
		});

		it.each([
			['number', 42, /Context must be text.*number/],
			['boolean', true, /Context must be text.*boolean/],
			['array', ['title'], /Context must be text.*a list/],
			['object', { title: 'x' }, /Context must be text.*object/],
		])('rejects non-string context expression (%s) before calling the API', async (_label, context, pattern) => {
			const ctx = createContext(
				{ operation: 'reviewDraft', draft: 'It launched last year.', reviewOptions: { context } },
				noCall,
			);
			await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(pattern);
			expect(ctx.httpMock).not.toHaveBeenCalled();
		});

		it('rejects binary upload with non-empty context BEFORE uploading to /review/file', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 binary-context-test');
			const ctx = createContext(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					waitForCompletion: false,
					reviewOptions: { context: 'Background title' },
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
				[{ file: { buffer: dummyPdf, fileName: 'report.pdf', mimeType: 'application/pdf' } }],
			);
			await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(
				/Context is only supported for text reviews, not uploaded files/,
			);
			expect(ctx.httpMock).not.toHaveBeenCalled();
		});

		it('allows binary upload when context is blank whitespace and sends no context field', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 binary-blank-context');
			let captured: IHttpRequestOptions | undefined;
			await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					waitForCompletion: false,
					reviewOptions: { context: '   ' },
				},
				(options) => {
					captured = options;
					return { review_id: 'rev_bin_ok', status: 'queued' };
				},
				false,
				1,
				{ typeVersion: 2 },
				[{ file: { buffer: dummyPdf, fileName: 'report.pdf', mimeType: 'application/pdf' } }],
			);
			expect(captured?.url).toBe('/review/file');
			expect((captured!.body as Buffer).toString('utf8')).not.toContain('name="context"');
		});
	});

	describe('reviewOptions.excludeSources', () => {
		it('forwards parsed exclude_sources in JSON body, omits when blank, and preserves Idempotency-Key parity', async () => {
			const captured: Array<{ body: IDataObject; key: string }> = [];
			const run = (reviewOptions: IDataObject) =>
				runNode(
					{
						operation: 'reviewDraft',
						draft: 'Revenue grew 12% in Q4.',
						waitForCompletion: false,
						reviewOptions,
					},
					(options) => {
						captured.push({
							body: options.body as IDataObject,
							key: String((options.headers as IDataObject)?.['Idempotency-Key'] ?? ''),
						});
						return { review_id: 'rev_excl', status: 'queued' };
					},
					false,
					1,
					{ typeVersion: 2 },
				);

			await run({});
			await run({ excludeSources: '  , ,  ' });
			await run({ excludeSources: ' acme.com, https://example.com/self, 10.1038/nature12373 ' });
			await run({ excludeSources: 'other.org' });

			expect(captured).toHaveLength(4);
			expect(captured[0].body).not.toHaveProperty('exclude_sources');
			expect(captured[1].body).not.toHaveProperty('exclude_sources');
			expect(captured[2].body.exclude_sources).toEqual([
				'acme.com',
				'https://example.com/self',
				'10.1038/nature12373',
			]);
			expect(captured[3].body.exclude_sources).toEqual(['other.org']);

			expect(captured[1].key).toBe(captured[0].key);
			expect(captured[2].key).not.toBe(captured[0].key);
			expect(captured[3].key).not.toBe(captured[2].key);
		});

		it('preserves literal commas inside excluded source URLs (multiline, quoted, and unquoted)', async () => {
			const captured: Array<string[]> = [];
			const run = (excludeSources: string) =>
				runNode(
					{
						operation: 'reviewDraft',
						draft: 'Paris, Texas was released in 1984.',
						waitForCompletion: false,
						reviewOptions: { excludeSources },
					},
					(options) => {
						captured.push((options.body as IDataObject).exclude_sources as string[]);
						return { review_id: 'rev_comma', status: 'queued' };
					},
					false,
					1,
					{ typeVersion: 2 },
				);

			// Multiline: splits on newlines only, keeping literal commas intact.
			await run('https://en.wikipedia.org/wiki/Paris,_Texas\nexample.com');
			// Single-line double-quoted entry with commas.
			await run('"https://en.wikipedia.org/wiki/Paris,_Texas", example.com');
			// Single-line unquoted URL with literal comma + comma-space separator.
			await run('https://en.wikipedia.org/wiki/Paris,_Texas, example.com');
			// Single-line lone unquoted URL with literal comma.
			await run('https://en.wikipedia.org/wiki/Paris,_Texas');

			expect(captured).toEqual([
				['https://en.wikipedia.org/wiki/Paris,_Texas', 'example.com'],
				['https://en.wikipedia.org/wiki/Paris,_Texas', 'example.com'],
				['https://en.wikipedia.org/wiki/Paris,_Texas', 'example.com'],
				['https://en.wikipedia.org/wiki/Paris,_Texas'],
			]);
		});

		it('forwards JSON-encoded exclude_sources on binary /review/file and omits when blank', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 binary-exclude-test');
			const captured: Array<{ bodyText: string; key: string; url?: string }> = [];
			const run = (reviewOptions: IDataObject) =>
				runNode(
					{
						operation: 'reviewDraft',
						inputSource: 'binary',
						binaryPropertyName: 'file',
						waitForCompletion: false,
						reviewOptions,
					},
					(options) => {
						captured.push({
							url: options.url,
							bodyText: (options.body as Buffer).toString('utf8'),
							key: String((options.headers as IDataObject)?.['Idempotency-Key'] ?? ''),
						});
						return { review_id: 'rev_bin_excl', status: 'queued' };
					},
					false,
					1,
					{ typeVersion: 2 },
					[{ file: { buffer: dummyPdf, fileName: 'report.pdf', mimeType: 'application/pdf' } }],
				);

			await run({});
			await run({ excludeSources: '  \n  \r\n ' });
			await run({ excludeSources: 'acme.com\nhttps://example.com/self' });

			expect(captured).toHaveLength(3);
			for (const c of captured) expect(c.url).toBe('/review/file');
			expect(captured[0].bodyText).not.toContain('name="exclude_sources"');
			expect(captured[1].bodyText).not.toContain('name="exclude_sources"');
			expect(captured[1].key).toBe(captured[0].key);
			expect(captured[2].bodyText).toContain('name="exclude_sources"');
			expect(captured[2].bodyText).toContain('["acme.com","https://example.com/self"]');
			expect(captured[2].key).not.toBe(captured[0].key);
		});

		it('accepts 20 entries and rejects >20 entries or non-string expressions before any HTTP call', async () => {
			const twenty = Array.from({ length: 20 }, (_, i) => `ex${i}.com`).join(', ');
			const ok = await runNode(
				{
					operation: 'reviewDraft',
					draft: 'Draft text.',
					waitForCompletion: false,
					reviewOptions: { excludeSources: twenty },
				},
				() => ({ review_id: 'rev_20', status: 'queued' }),
				false,
				1,
				{ typeVersion: 2 },
			);
			expect((ok.calls[0].body as IDataObject).exclude_sources).toHaveLength(20);

			const twentyOne = Array.from({ length: 21 }, (_, i) => `ex${i}.com`).join('\n');
			const overText = createContext(
				{
					operation: 'reviewDraft',
					draft: 'Draft text.',
					waitForCompletion: false,
					reviewOptions: { excludeSources: twentyOne },
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			);
			await expect(new Lenz().execute.call(overText.ctx)).rejects.toThrow(
				/Exclude Sources can hold at most 20 entries, got 21/,
			);
			expect(overText.httpMock).not.toHaveBeenCalled();

			const overBinary = createContext(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					waitForCompletion: false,
					reviewOptions: { excludeSources: twentyOne },
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
				[{ file: { buffer: Buffer.from('%PDF-1.4 x'), fileName: 'a.pdf', mimeType: 'application/pdf' } }],
			);
			await expect(new Lenz().execute.call(overBinary.ctx)).rejects.toThrow(
				/Exclude Sources can hold at most 20 entries, got 21/,
			);
			expect(overBinary.httpMock).not.toHaveBeenCalled();

			for (const [bad, label] of [
				[['acme.com'], 'a list'],
				[{ domain: 'acme.com' }, 'object'],
				[42, 'number'],
			] as const) {
				const badCtx = createContext(
					{
						operation: 'reviewDraft',
						draft: 'Draft text.',
						waitForCompletion: false,
						reviewOptions: { excludeSources: bad },
					},
					noCall,
					false,
					1,
					{ typeVersion: 2 },
				);
				await expect(new Lenz().execute.call(badCtx.ctx)).rejects.toThrow(
					new RegExp(`Exclude Sources must be text, but the expression returned ${label}`),
				);
				expect(badCtx.httpMock).not.toHaveBeenCalled();
			}
		});

		it('leaves v1 reviewDraft untouched (ignores reviewOptions.excludeSources)', async () => {
			let captured: IDataObject | undefined;
			await runNode(
				{
					operation: 'reviewDraft',
					draft: 'Legacy v1 draft.',
					waitForCompletion: false,
					reviewOptions: { excludeSources: 'acme.com' },
				},
				(options) => {
					captured = options.body as IDataObject;
					return { review_id: 'rev_v1', status: 'queued' };
				},
				false,
				1,
				{ typeVersion: 1.4 },
			);
			expect(captured).toBeDefined();
			expect(captured).not.toHaveProperty('exclude_sources');
		});
	});

	describe('v2 extract context', () => {
		it('forwards trimmed context on text /extract, omits when blank, and preserves Idempotency-Key parity', async () => {
			const captured: Array<{ body: IDataObject; key: string }> = [];
			const run = (context?: unknown) =>
				runNode(
					{
						operation: 'extract',
						text: 'It grew 12% in Q4.',
						...(context !== undefined ? { context } : {}),
					},
					(options) => {
						captured.push({
							body: options.body as IDataObject,
							key: String((options.headers as IDataObject)?.['Idempotency-Key'] ?? ''),
						});
						return {
							status: 'ready',
							statements: [{ statement: 'Acme Corp grew 12% in Q4.', positions: null }],
						};
					},
					false,
					1,
					{ typeVersion: 2 },
				);

			await run(undefined);
			await run('   \n\t  ');
			await run('  Acme Corp Q4 2025 Earnings  ');
			await run('Beta Corp Q4 2025 Earnings');

			expect(captured).toHaveLength(4);
			expect(captured[0].body).not.toHaveProperty('context');
			expect(captured[1].body).not.toHaveProperty('context');
			expect(captured[2].body.context).toBe('Acme Corp Q4 2025 Earnings');
			expect(captured[3].body.context).toBe('Beta Corp Q4 2025 Earnings');

			expect(captured[1].key).toBe(captured[0].key);
			expect(captured[2].key).not.toBe(captured[0].key);
			expect(captured[3].key).not.toBe(captured[2].key);
		});

		it('enforces the 1,500 Unicode code-point cap and rejects non-string expressions before any HTTP call', async () => {
			const maxEmoji = '🙂'.repeat(1500);
			expect(maxEmoji.length).toBe(3000);
			const ok = await runNode(
				{ operation: 'extract', text: 'Revenue grew 12%.', context: maxEmoji },
				() => ({ status: 'ready', statements: [{ statement: 'Revenue grew 12%.', positions: null }] }),
				false,
				1,
				{ typeVersion: 2 },
			);
			expect((ok.calls[0].body as IDataObject).context).toBe(maxEmoji);

			const overEmoji = '🙂'.repeat(1501);
			const overCtx = createContext(
				{ operation: 'extract', text: 'Revenue grew 12%.', context: overEmoji },
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			);
			await expect(new Lenz().execute.call(overCtx.ctx)).rejects.toThrow(
				/Context can be at most 1500 characters, got 1501/,
			);
			expect(overCtx.httpMock).not.toHaveBeenCalled();

			for (const [bad, label] of [
				[['a'], 'a list'],
				[{ title: 'Q4' }, 'object'],
				[123, 'number'],
			] as const) {
				const badCtx = createContext(
					{ operation: 'extract', text: 'Revenue grew 12%.', context: bad },
					noCall,
					false,
					1,
					{ typeVersion: 2 },
				);
				await expect(new Lenz().execute.call(badCtx.ctx)).rejects.toThrow(
					new RegExp(`Context must be text, but the expression returned ${label}`),
				);
				expect(badCtx.httpMock).not.toHaveBeenCalled();
			}
		});

		it('rejects binary upload with non-empty context before uploading and allows blank context on binary', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 extract-binary-context');
			const badCtx = createContext(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					context: 'Background title',
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
				[{ file: { buffer: dummyPdf, fileName: 'report.pdf', mimeType: 'application/pdf' } }],
			);
			await expect(new Lenz().execute.call(badCtx.ctx)).rejects.toThrow(
				/Context is only supported for text extractions, not uploaded files/,
			);
			expect(badCtx.httpMock).not.toHaveBeenCalled();

			let captured: IHttpRequestOptions | undefined;
			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					context: '   ',
				},
				(options) => {
					captured = options;
					return { status: 'ready', statements: [] };
				},
				false,
				1,
				{ typeVersion: 2 },
				[{ file: { buffer: dummyPdf, fileName: 'report.pdf', mimeType: 'application/pdf' } }],
			);
			expect(captured?.url).toBe('/extract/file');
			expect((captured!.body as Buffer).toString('utf8')).not.toContain('name="context"');
		});

		it('rejects bare HTTP(S) URL + non-empty context before submission while allowing prose containing URLs', async () => {
			for (const urlText of ['https://example.com/article', '  HTTP://EXAMPLE.COM/page  ']) {
				const badCtx = createContext(
					{ operation: 'extract', text: urlText, context: 'Acme Corp Q4' },
					noCall,
					false,
					1,
					{ typeVersion: 2 },
				);
				await expect(new Lenz().execute.call(badCtx.ctx)).rejects.toThrow(
					/Context is only supported for text extractions, not bare URLs/,
				);
				expect(badCtx.httpMock).not.toHaveBeenCalled();
			}

			// Bare URL with blank context is still allowed.
			const blankUrl = await runNode(
				{ operation: 'extract', text: 'https://example.com/article', context: '   ' },
				() => ({ status: 'ready', statements: [] }),
				false,
				1,
				{ typeVersion: 2 },
			);
			expect((blankUrl.calls[0].body as IDataObject).text).toBe('https://example.com/article');
			expect(blankUrl.calls[0].body as IDataObject).not.toHaveProperty('context');

			// Prose containing a URL + context is allowed.
			const prose = await runNode(
				{
					operation: 'extract',
					text: 'See https://example.com/article for Q4 revenue numbers.',
					context: 'Acme Corp Q4 2025 Earnings',
				},
				() => ({ status: 'ready', statements: [] }),
				false,
				1,
				{ typeVersion: 2 },
			);
			expect((prose.calls[0].body as IDataObject).context).toBe('Acme Corp Q4 2025 Earnings');
		});

		it('leaves v1 extract untouched (ignores context)', async () => {
			let captured: IDataObject | undefined;
			await runNode(
				{ operation: 'extract', text: 'Revenue grew 12%.', context: 'Ignored on v1' },
				(options) => {
					captured = options.body as IDataObject;
					return { status: 'ready', statements: [] };
				},
				false,
				1,
				{ typeVersion: 1.4 },
			);
			expect(captured).toBeDefined();
			expect(captured).not.toHaveProperty('context');
		});
	});

	describe('searched_pages on a review row', () => {
		const withPages = (): IDataObject => ({
			...completedReview('issues_found'),
			claims: [
				{
					claim_index: 0,
					assessment: {
						verdict: 'False',
						confidence: 'high',
						searched_pages: [{ title: 'A page', url: 'https://example.org/a' }],
					},
				},
				{ claim_index: 1, assessment: { verdict: 'True', confidence: 'high', searched_pages: [] } },
			],
		});

		it('reaches the output of Review Draft as the API sent it', async () => {
			const { output } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) =>
				options.method === 'POST' ? { review_id: 'rev_1', status: 'queued' } : withPages(),
			);
			const claims = (output[0].json as IDataObject).claims as Array<{ assessment: IDataObject }>;
			expect(claims[0].assessment.searched_pages).toEqual([
				{ title: 'A page', url: 'https://example.org/a' },
			]);
			expect(claims[1].assessment.searched_pages).toEqual([]);
		});

		it('reaches the output of Get Review', async () => {
			const { output } = await runNode({ operation: 'getReview', reviewId: 'rev_1' }, withPages);
			const claims = (output[0].json as IDataObject).claims as Array<{ assessment: IDataObject }>;
			expect(claims[0].assessment.searched_pages).toEqual([
				{ title: 'A page', url: 'https://example.org/a' },
			]);
		});
	});

	it('sends top-level max_checks (default 30) and no escalate block when no option is set', async () => {
		const { calls, output } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) =>
			options.method === 'POST' ? { review_id: 'rev_1', status: 'queued' } : completedReview('clean'),
		);
		expect(calls[0].body).toEqual({ text: 'x', max_checks: 30 });
		expect((output[0].json as IDataObject).passed).toBe(true);
	});

	it('returns the review_id at once without waiting', async () => {
		const { output, calls } = await runNode(
			{ operation: 'reviewDraft', draft: 'x', waitForCompletion: false },
			() => ({ review_id: 'rev_9', status: 'queued' }),
		);
		expect(calls).toHaveLength(1);
		expect(output[0].json).toMatchObject({ status: 'queued', review_id: 'rev_9' });
	});

	it('passed is null on a failed review, which has no outcome to judge', async () => {
		const { output } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) =>
			options.method === 'POST'
				? { review_id: 'rev_1', status: 'queued' }
				: { review_id: 'rev_1', status: 'failed', outcome: null, failure: { code: 'x' } },
		);
		expect((output[0].json as IDataObject).passed).toBeNull();
	});

	it('retries a 503 poll instead of losing a paid review', async () => {
		let polls = 0;
		const { output } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) => {
			if (options.method === 'POST') return { review_id: 'rev_1', status: 'queued' };
			polls += 1;
			if (polls === 1) throw apiError(503);
			return completedReview('clean');
		});
		expect(polls).toBe(2);
		expect((output[0].json as IDataObject).outcome).toBe('clean');
	});

	it('reports a timeout with the review_id when Max Wait runs out', async () => {
		const realNow = Date.now;
		let now = realNow();
		const spy = jest.spyOn(Date, 'now').mockImplementation(() => (now += 4000));
		try {
			const { output } = await runNode(
				{ operation: 'reviewDraft', draft: 'x', reviewOptions: { maxWaitSeconds: 10 } },
				(options) =>
					options.method === 'POST'
						? { review_id: 'rev_1', status: 'queued' }
						: { review_id: 'rev_1', status: 'verifying' },
			);
			expect(output[0].json).toMatchObject({
				status: 'timeout',
				passed: null,
				review_id: 'rev_1',
				last_status: 'verifying',
			});
		} finally {
			spy.mockRestore();
		}
	});

	it('refuses a non-numeric Max Wait before submitting anything', async () => {
		const ctx = createContext(
			{ operation: 'reviewDraft', draft: 'x', reviewOptions: { maxWaitSeconds: 'soon' } },
			noCall,
		);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/Max Wait/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it('hands back the review_id on the error output when a poll fails for good', async () => {
		const { output } = await runNode(
			{ operation: 'reviewDraft', draft: 'x' },
			(options) => {
				if (options.method === 'POST') return { review_id: 'rev_7', status: 'queued' };
				throw apiError(404);
			},
			true,
		);
		expect((output[0].json as IDataObject).review_id).toBe('rev_7');
	});

	it('skips an empty draft without calling the API', async () => {
		const { output } = await runNode({ operation: 'reviewDraft', draft: '   ' }, noCall);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
	});

	it('Get Review fetches by id, using repeatable canonical ?triage= params when Issues Only is enabled', async () => {
		const { output, calls } = await runNode(
			{ operation: 'getReview', reviewId: ' rev/1 ', issuesOnly: true },
			() => completedReview('clean'),
		);
		expect(calls[0].url).toBe('/reviews/rev%2F1');
		expect(calls[0].qs).toEqual({ triage: ['fix', 'review', 'not_checked'] });
		expect(calls[0].qs).not.toHaveProperty('view');
		expect(calls[0].arrayFormat).toBe('repeat');
		expect((output[0].json as IDataObject).passed).toBe(true);
	});
});

describe('Lenz node - Get Many Reviews', () => {
	it('forwards optional status and created_after filters on GET /reviews', async () => {
		const { output, calls } = await runNode(
			{
				operation: 'listReviews',
				limit: 5,
				reviewFilters: { status: 'completed', createdAfter: '2026-10-01T00:00:00Z' },
			},
			() => ({
				items: [{ review_id: 'rev_filtered', status: 'completed', result: 'clean' }],
				total: 1,
				page: 1,
				page_size: 5,
			}),
		);
		expect(calls[0].url).toBe('/reviews');
		expect(calls[0].qs).toEqual({
			page: 1,
			page_size: 5,
			status: 'completed',
			created_after: '2026-10-01T00:00:00Z',
		});
		expect(output[0].json).toMatchObject({ review_id: 'rev_filtered', passed: true });
	});
	it('returns each listed review as its own item, honouring the limit', async () => {
		const responder: Responder = (options) => {
			expect(options.url).toBe('/reviews');
			expect(options.qs).toEqual({ page: 1, page_size: 2 });
			return {
				items: [
					{ review_id: 'rev_1', status: 'completed', result: 'clean' },
					{ review_id: 'rev_2', status: 'completed', result: 'issues_found' },
				],
				total: 10,
				page: 1,
				page_size: 2,
			};
		};
		const { output, calls } = await runNode({ operation: 'listReviews', limit: 2 }, responder);
		expect(output).toHaveLength(2);
		expect(calls).toHaveLength(1);
		expect((output[0].json as IDataObject).review_id).toBe('rev_1');
		expect((output[0].json as IDataObject).passed).toBe(true);
		expect((output[1].json as IDataObject).review_id).toBe('rev_2');
		expect((output[1].json as IDataObject).passed).toBe(false);
	});

	it('pages through every review when Return All is set', async () => {
		const firstPage = Array.from({ length: 100 }, (_, i) => ({
			review_id: `rev_a${i}`,
			status: 'completed',
			outcome: 'clean',
		}));
		const secondPage = Array.from({ length: 50 }, (_, i) => ({
			review_id: `rev_b${i}`,
			status: 'completed',
			outcome: 'clean',
		}));
		const responder: Responder = (options) => {
			const page = (options.qs as IDataObject).page as number;
			expect((options.qs as IDataObject).page_size).toBe(100);
			return {
				items: page === 1 ? firstPage : secondPage,
				total: 150,
				page,
				page_size: 100,
			};
		};
		const { output, calls } = await runNode(
			{ operation: 'listReviews', returnAll: true },
			responder,
		);
		expect(output).toHaveLength(150);
		expect(calls).toHaveLength(2);
		expect((output[0].json as IDataObject).review_id).toBe('rev_a0');
		expect((output[149].json as IDataObject).review_id).toBe('rev_b49');
	});

	it('keeps page_size constant past 100 so a Limit never duplicates or skips rows', async () => {
		const all = Array.from({ length: 200 }, (_, i) => ({
			review_id: `rev_${i}`,
			status: 'completed',
			outcome: 'clean',
		}));
		const responder: Responder = (options) => {
			const { page, page_size } = options.qs as { page: number; page_size: number };
			const start = (page - 1) * page_size;
			return { items: all.slice(start, start + page_size), total: all.length, page, page_size };
		};

		const { output, calls } = await runNode({ operation: 'listReviews', limit: 150 }, responder);

		const ids = output.map((o) => (o.json as IDataObject).review_id);
		expect(ids).toHaveLength(150);
		expect(new Set(ids).size).toBe(150);
		expect(ids[0]).toBe('rev_0');
		expect(ids[149]).toBe('rev_149');
		const sizes = calls.map((c) => (c.qs as IDataObject).page_size);
		expect(new Set(sizes).size).toBe(1);
		expect(sizes[0]).toBe(100);
	});

	it('shapes output with withPassed: sets passed, claim_limit_reached from warnings/unchecked, and failure_reason', async () => {
		const responder: Responder = () => ({
			items: [
				{
					review_id: 'rev_clean',
					status: 'completed',
					result: 'clean',
					warnings: [{ code: 'limit_exceeded', verifier: 'fact', message: 'Budget cap reached.' }],
					unchecked: [],
				},
				{
					review_id: 'rev_failed',
					status: 'failed',
					failure: {
						code: 'no_checkable_claim',
						message: 'No factual claims found to verify',
					},
				},
				{
					review_id: 'rev_running',
					status: 'running',
				},
			],
			total: 3,
			page: 1,
			page_size: 3,
		});

		const { output } = await runNode({ operation: 'listReviews', limit: 3 }, responder);
		expect(output).toHaveLength(3);

		const item0 = output[0].json as IDataObject;
		expect(item0.passed).toBe(true);
		expect(item0.claim_limit_reached).toBe(true);
		expect(item0.citation_limit_reached).toBe(false);

		const item1 = output[1].json as IDataObject;
		expect(item1.passed).toBeNull();
		expect((item1.failure as IDataObject).code).toBe('no_checkable_claim');
		expect((item1.failure as IDataObject).failure_reason).toBe('no_claim');

		const item2 = output[2].json as IDataObject;
		expect(item2.passed).toBeNull();
	});
});

describe('Lenz node - a job accepted without its ID', () => {
	it.each([
		['reviewDraft', { draft: 'x' }, /returned no review_id/],
		['checkCitations', { citationInput: 'text', citationText: 'See [1].' }, /returned no review_id/],
		[
			'checkCitations',
			{ citationInput: 'pairs', citationPairs: { pair: [{ statement: 'A', url: 'https://a.example' }] } },
			/returned no check_id/,
		],
	])('%s fails with a message instead of polling an empty ID', async (operation, params, message) => {
		const { calls, output } = await runNode({ operation, ...params }, () => ({ status: 'queued' }), true);
		expect(calls).toHaveLength(1);
		expect(String((output[0].json as IDataObject).error)).toMatch(message);
	});
});

describe('Lenz node - Check Citations routed onto /review and /check', () => {
	const completedReview: IDataObject = {
		review_id: 'rev_cc1',
		status: 'completed',
		result: 'clean',
		findings: [],
	};
	const completedCheck: IDataObject = {
		check_id: 'chk_cc1',
		verifier: 'citation',
		status: 'completed',
		result: 'clean',
		findings: [],
	};

	it('checks a text via POST /review with verifiers=["citation"] and max_checks', async () => {
		const { calls, output } = await runNode(
			{ operation: 'checkCitations', citationInput: 'text', citationText: 'See [1].', maxCitations: 5 },
			(options) =>
				options.method === 'POST' ? { review_id: 'rev_cc1', status: 'queued' } : completedReview,
		);
		expect(calls[0].url).toBe('/review');
		expect(calls[0].body).toEqual({ text: 'See [1].', verifiers: ['citation'], max_checks: 5 });
		expect(calls[0].body).not.toHaveProperty('max_citations');
		expect(calls[1].url).toBe('/reviews/rev_cc1');
		expect((output[0].json as IDataObject).passed).toBe(true);
		expect((output[0].json as IDataObject).citecheck_id).toBe('rev_cc1');
	});

	it('sends pairs via POST /check with verifier="citation", never max_citations', async () => {
		const { calls } = await runNode(
			{
				operation: 'checkCitations',
				citationInput: 'pairs',
				citationPairs: {
					pair: [
						{ statement: ' A ', url: ' https://a.example ' },
						{ statement: 'B', doi: '10.1038/nature12373' },
						{ statement: 'C', cite: ' 42 U.S.C. § 1983 ' },
					],
				},
			},
			(options) =>
				options.method === 'POST' ? { check_id: 'chk_cc1', status: 'queued' } : completedCheck,
		);
		expect(calls[0].url).toBe('/check');
		expect(calls[0].body).toEqual({
			verifier: 'citation',
			items: [
				{ statement: 'A', url: 'https://a.example' },
				{ statement: 'B', doi: '10.1038/nature12373' },
				{ statement: 'C', cite: '42 U.S.C. § 1983' },
			],
		});
		expect(calls[1].url).toBe('/checks/chk_cc1');
	});

	it('sends pairs with source_text, published_date, and standalone source_text', async () => {
		const { calls } = await runNode(
			{
				operation: 'checkCitations',
				citationInput: 'pairs',
				citationPairs: {
					pair: [
						{
							statement: 'A',
							url: 'https://paywalled.example',
							source_text: 'Full text behind paywall',
							published_date: '2026-03-01',
						},
						{ statement: 'B', source_text: 'Offline internal document' },
						{ statement: 'C', source_text: 'Dated document', published_date: '2026-05-10' },
						{ statement: 'D', doi: '10.1038/example', source_text: 'Paper text' },
					],
				},
			},
			(options) =>
				options.method === 'POST' ? { check_id: 'chk_cc1', status: 'queued' } : completedCheck,
		);
		expect(calls[0].url).toBe('/check');
		expect(calls[0].body).toEqual({
			verifier: 'citation',
			items: [
				{
					statement: 'A',
					url: 'https://paywalled.example',
					source_text: 'Full text behind paywall',
					published_date: '2026-03-01',
				},
				{ statement: 'B', source_text: 'Offline internal document' },
				{ statement: 'C', source_text: 'Dated document', published_date: '2026-05-10' },
				{ statement: 'D', doi: '10.1038/example', source_text: 'Paper text' },
			],
		});
	});

	it('submits supplied_sources on checkCitations from additionalFields', async () => {
		const { calls } = await runNode(
			{
				operation: 'checkCitations',
				citationInput: 'text',
				citationText: 'See [1].',
				additionalFields: {
					supplied_sources: {
						sources: [{ text: 'Source reference text', cite: '42 U.S.C. § 1983' }],
					},
				},
			},
			(options) =>
				options.method === 'POST' ? { review_id: 'rev_cc1', status: 'queued' } : completedReview,
		);
		expect(calls[0].url).toBe('/review');
		expect(calls[0].body).toEqual({
			text: 'See [1].',
			verifiers: ['citation'],
			max_checks: 20,
			supplied_sources: [{ text: 'Source reference text', cite: '42 U.S.C. § 1983' }],
		});
	});

	it.each([
		[{ statement: 'A' }],
		[{ statement: 'A', url: 'https://a.example', doi: '10.1/x' }],
		[{ statement: 'A', doi: '10.1/x', cite: '42 U.S.C. § 1983' }],
		[{ statement: 'A', url: 'https://a.example', doi: '10.1/x', source_text: 'Full text' }],
		[{ url: 'https://a.example' }],
	])('refuses a pair without a statement and exactly one source, before submitting: %j', async (pair) => {
		const ctx = createContext(
			{ operation: 'checkCitations', citationInput: 'pairs', citationPairs: { pair: [pair] } },
			noCall,
		);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/exactly one source/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it('Get Citation Check fetches via GET /checks/{id}, falling back to GET /reviews/{id} on 404', async () => {
		const { calls, output } = await runNode(
			{ operation: 'getCitationCheck', citecheckId: 'chk_cc1' },
			() => completedCheck,
		);
		expect(calls[0].url).toBe('/checks/chk_cc1');
		expect((output[0].json as IDataObject).result).toBe('clean');
		expect((output[0].json as IDataObject).passed).toBe(true);

		const fallback = await runNode(
			{ operation: 'getCitationCheck', citecheckId: 'rev_cc1' },
			(options) => {
				if (options.url === '/checks/rev_cc1') {
					throw apiError(404, { code: 'not_found', detail: 'Check not found.' });
				}
				return completedReview;
			},
		);
		expect(fallback.calls.map((c) => c.url)).toEqual(['/checks/rev_cc1', '/reviews/rev_cc1']);
		expect((fallback.output[0].json as IDataObject).passed).toBe(true);
	});
});

describe('Lenz node - Review hardening', () => {
	const done: IDataObject = { review_id: 'rev_1', status: 'completed', outcome: 'clean' };

	it('waits for a slot when three reviews are already running, then submits', async () => {
		let posts = 0;
		const { output } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) => {
			if (options.method === 'POST') {
				posts += 1;
				if (posts === 1) {
					throw apiError(429, { code: 'review_in_flight', detail: 'busy', retry_after: 60 });
				}
				return { review_id: 'rev_1', status: 'queued' };
			}
			return done;
		});
		expect(posts).toBe(2);
		expect((output[0].json as IDataObject).outcome).toBe('clean');
	});

	it('words the in-flight cap as a concurrency limit, not a plan limit', async () => {
		const realNow = Date.now;
		let now = realNow();
		const spy = jest.spyOn(Date, 'now').mockImplementation(() => (now += 120000));
		try {
			const ctx = createContext({ operation: 'reviewDraft', draft: 'x' }, () => {
				throw apiError(429, { code: 'review_in_flight', detail: 'busy', retry_after: 60 });
			});
			const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
			expect((err as Error).message).toMatch(/already has 3 reviews running/);
			const description = (err as { description?: string }).description ?? '';
			expect(description).toMatch(/not a plan limit/);
			expect(description).not.toMatch(/raise the cap|lenz\.io\/plans/);
		} finally {
			spy.mockRestore();
		}
	});

	it('takes the job a 409 idempotency_conflict names as the accepted one', async () => {
		const { output, calls } = await runNode({ operation: 'reviewDraft', draft: 'x' }, (options) => {
			if (options.method === 'POST') {
				throw apiError(409, { code: 'idempotency_conflict', detail: 'creating', review_id: 'rev_9' });
			}
			return { ...done, review_id: 'rev_9' };
		});
		expect(calls.filter((c) => c.method === 'POST')).toHaveLength(1);
		expect(calls[1].url).toBe('/reviews/rev_9');
		expect((output[0].json as IDataObject).review_id).toBe('rev_9');
	});

	it('names the reviews already accepted when a later item fails for good', async () => {
		let posts = 0;
		const ctx = createContext(
			{ operation: 'reviewDraft', draft: 'x', waitForCompletion: false },
			(options) => {
				if (options.method !== 'POST') return done;
				posts += 1;
				if (posts === 1) return { review_id: 'rev_first', status: 'queued' };
				throw apiError(402, { code: 'no_credits', detail: 'No remaining credits.' });
			},
			false,
			2,
		);
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as { description?: string }).description ?? '').toMatch(/review_id rev_first/);
	});

	it('gives citations_unavailable the transient wording, not n8n\'s retry advice', async () => {
		const ctx = createContext(
			{ operation: 'checkCitations', citationInput: 'text', citationText: 'See [1].' },
			() => {
				throw apiError(503, { code: 'citations_unavailable', detail: 'off', retry_after: 120 });
			},
		);
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as Error).message).toMatch(/citation checking is switched off/);
		expect((err as { description?: string }).description ?? '').toMatch(/Nothing was charged/);
	});

	it('ignores legacy escalate verdicts option and sends canonical max_checks (default 30)', async () => {
		const { calls } = await runNode(
			{ operation: 'reviewDraft', draft: 'x', reviewOptions: { verdicts: 'False, Mixed' } },
			(options) => (options.method === 'POST' ? { review_id: 'rev_1', status: 'queued' } : { ...done, result: 'clean' }),
		);
		expect(calls[0].body).toEqual({ text: 'x', max_checks: 30 });
		expect(calls[0].body).not.toHaveProperty('escalate');
	});

	it.each([
		[{ maxAssessments: 101 }, /Max Quick Checks/],
		[{ maxChecks: 101 }, /Max Checks/],
	])('refuses option %j before anything is charged', async (options, message) => {
		const ctx = createContext({ operation: 'reviewDraft', draft: 'x', reviewOptions: options }, noCall);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(message);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it.each([0, 25, ''])('refuses Max Citations %p for a text before submitting', async (maxCitations) => {
		const ctx = createContext(
			{ operation: 'checkCitations', citationInput: 'text', citationText: 'See [1].', maxCitations },
			noCall,
		);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/Max Citations/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it('sends the Webhook URL from Options', async () => {
		const { calls } = await runNode(
			{
				operation: 'checkCitations',
				citationInput: 'text',
				citationText: 'See [1].',
				waitForCompletion: false,
				citationOptions: { webhookUrl: ' https://hooks.example/x ' },
			},
			() => ({ review_id: 'rev_cc1', status: 'queued' }),
		);
		expect((calls[0].body as IDataObject).webhook_url).toBe('https://hooks.example/x');
	});
});

describe('Lenz node - OAuth not connected', () => {
	it('says to connect the credential instead of n8n\'s signing error', async () => {
		const ctx = createContext({ operation: 'usage', authentication: 'oAuth2' }, () => {
			throw new Error('Unable to sign without access token');
		});
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as Error).message).toMatch(/not connected yet/);
		expect((err as { description?: string }).description ?? '').toMatch(/Connect my account/);
	});

	it('leaves the same text alone on an API key credential', async () => {
		const ctx = createContext({ operation: 'usage', authentication: 'apiKey' }, () => {
			throw new Error('Unable to sign without access token');
		});
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as Error).message).not.toMatch(/not connected yet/);
	});
});

describe('Lenz node - second review fixes', () => {
	const done: IDataObject = { review_id: 'rev_1', status: 'completed', result: 'clean' };
	const accept: Responder = (options) =>
		options.method === 'POST' ? { review_id: 'rev_1', status: 'queued' } : done;

	it('never sends escalate even when legacy verdicts/confidence options are present', async () => {
		const { calls } = await runNode(
			{ operation: 'reviewDraft', draft: 'x', reviewOptions: { verdicts: [], confidence: ['low'] } },
			accept,
		);
		expect(calls[0].body).toEqual({ text: 'x', max_checks: 30 });
		expect(calls[0].body).not.toHaveProperty('escalate');
	});

	it.each(['OAuth credentials not connected', 'Unable to sign without access token'])(
		'explains "%s" on an OAuth credential',
		async (text) => {
			const ctx = createContext({ operation: 'usage', authentication: 'oAuth2' }, () => {
				throw new Error(text);
			});
			const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
			expect((err as Error).message).toMatch(/not connected yet/);
		},
	);

	it.each(['', null])('Verify still reads an empty Max Wait (%p) as the 10s floor', async (maxWaitSeconds) => {
		const { calls } = await runNode(
			{ operation: 'verify', claim: 'Some claim', maxWaitSeconds },
			(options) =>
				options.method === 'POST'
					? { check_id: 'chk_1', status: 'queued' }
					: {
							check_id: 'chk_1',
							status: 'completed',
							findings: [{ index: 0, verifier: 'fact', status: 'completed', statement: 'Some claim', verdict: 'Accurate' }],
						},
		);
		expect(calls[0].method).toBe('POST');
	});

	it('names earlier Verify check_ids when a later item fails for good', async () => {
		let posts = 0;
		const ctx = createContext(
			{ operation: 'verify', claim: 'Some claim', waitForCompletion: false },
			() => {
				posts += 1;
				if (posts === 1) return { check_id: 'chk_first', status: 'queued' };
				throw apiError(402, { code: 'no_credits', detail: 'No remaining credits.' });
			},
			false,
			2,
		);
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		const description = (err as { description?: string }).description ?? '';
		expect(description).toMatch(/check_id chk_first/);
		expect(description).toMatch(/already accepted and charged/);
	});

	it('lists every earlier job: the note is the only place they survive', async () => {
		let posts = 0;
		const ctx = createContext(
			{ operation: 'reviewDraft', draft: 'x', waitForCompletion: false },
			(options) => {
				if (options.method !== 'POST') return done;
				posts += 1;
				if (posts <= 12) return { review_id: `rev_${posts}`, status: 'queued' };
				throw apiError(402, { code: 'no_credits', detail: 'No remaining credits.' });
			},
			false,
			13,
		);
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		const description = (err as { description?: string }).description ?? '';
		expect(description).toMatch(/rev_1\b/);
		expect(description).toMatch(/rev_12\b/);
	});

	it('explains a conflict that never names the job instead of n8n\'s "Conflict"', async () => {
		const ctx = createContext({ operation: 'reviewDraft', draft: 'x' }, () => {
			throw apiError(409, { code: 'idempotency_conflict', detail: 'creating' });
		});
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as Error).message).toMatch(/still being processed from an earlier attempt/);
		expect((err as { description?: string }).description ?? '').toMatch(/already retried for ~30 seconds/);
		const description = (err as { description?: string }).description ?? '';
		expect(description).toMatch(/Nothing new was charged/);
		expect(description).toMatch(/a new or re-run execution counts as a new request/);
		// Retry On Fail cannot outlast a 15-minute hold: never recommended.
		expect(description).not.toMatch(/Retry On Fail/);
	});

	it('keeps code idempotency_conflict on the error output', async () => {
		const { output } = await runNode(
			{ operation: 'reviewDraft', draft: 'x' },
			() => {
				throw apiError(409, { code: 'idempotency_conflict', detail: 'creating' });
			},
			true,
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(409);
		expect(json.code).toBe('idempotency_conflict');
		expect(String(json.error_description)).toMatch(/Nothing new was charged/);
	});

	it.each(['', null, -1, 101, 2.5])('refuses an invalid Max Checks expression (%p) before submitting', async (maxChecks) => {
		const ctx = createContext({ operation: 'reviewDraft', draft: 'x', reviewOptions: { maxChecks } }, noCall);
		await expect(new Lenz().execute.call(ctx.ctx)).rejects.toThrow(/Max Checks must be a whole number from 0 to 100/);
		expect(ctx.httpMock).not.toHaveBeenCalled();
	});

	it.each(['', null, '  '])('reads an empty review Max Wait (%p) as the 600s default, not the floor', async (maxWaitSeconds) => {
		const realNow = Date.now;
		const start = realNow();
		let now = start;
		const spy = jest.spyOn(Date, 'now').mockImplementation(() => (now += 30000));
		try {
			const { output } = await runNode(
				{ operation: 'reviewDraft', draft: 'x', reviewOptions: { maxWaitSeconds } },
				(options) =>
					options.method === 'POST'
						? { review_id: 'rev_1', status: 'queued' }
						: { review_id: 'rev_1', status: 'verifying' },
			);
			expect((output[0].json as IDataObject).status).toBe('timeout');
			// 30s per clock read: a 10s floor ends after one poll, 600s after many.
			expect(now - start).toBeGreaterThan(300000);
		} finally {
			spy.mockRestore();
		}
	});
});

describe('Lenz node - conflict on an operation that does not retry', () => {
	it('does not claim a retry or a job it never made', async () => {
		// Get Review: the review endpoints are the ones whose conflict carries
		// its code (elsewhere the node's error output has never had one).
		const ctx = createContext({ operation: 'getReview', reviewId: 'rev_1' }, () => {
			throw apiError(409, { code: 'idempotency_conflict', detail: 'busy' });
		});
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		const description = (err as { description?: string }).description ?? '';
		expect(description).toMatch(/Nothing new was charged/);
		expect(description).not.toMatch(/already retried/);
		expect(description).not.toMatch(/the job/);
	});
});

describe('Lenz node - No Public Record', () => {
	const noRecordCheck = (verdict = 'No Public Record'): IDataObject => ({
		check_id: 'chk_np',
		verifier: 'fact',
		status: 'completed',
		result: verdict === 'No Public Record' ? 'needs_review' : 'clean',
		warnings: [],
		findings: [
			{
				index: 0,
				verifier: 'fact',
				status: 'completed',
				statement: 'The mayor of Smalltown signed the order on 3 May.',
				verdict,
				confidence: 'medium',
				rationale: 'Lenz found no public record of this.',
				suggestion: { rewrite: null },
				fact: { sources: [] },
			},
		],
	});

	const verifyResponder =
		(terminal: IDataObject): Responder =>
		(options) => {
			if (options.method === 'POST' && options.url === '/check') return { check_id: 'chk_np', status: 'queued' };
			if (options.url === '/checks/chk_np') return terminal;
			throw new Error(`unexpected request: ${options.method} ${options.url}`);
		};

	it('Verify (Deep): passed is null, not false, and lenz_score is null', async () => {
		const { output } = await runNode(
			{ operation: 'verify', claim: 'x' },
			verifyResponder(noRecordCheck()),
			false,
			1,
			{ typeVersion: 1.3 },
		);
		const json = output[0].json as IDataObject;
		expect(json.status).toBe('completed');
		expect(json.passed).toBeNull();
		expect(json.verdict).toBe('No Public Record');
		expect(json.lenz_score).toBeNull();
		expect(json.confidence).toBe('medium');
		expect(json.suggested_rewrite).toBe('');
		expect(json.citations).toEqual([]);
	});

	it('Get Verify Status and Get Verification read it the same way', async () => {
		const status = await runNode({ operation: 'verifyStatus', taskId: 'chk_np' }, () => noRecordCheck());
		expect((status.output[0].json as IDataObject).passed).toBeNull();
		const stored = await runNode(
			{ operation: 'getVerification', verificationId: 'chk_np' },
			() => noRecordCheck(),
		);
		const json = stored.output[0].json as IDataObject;
		expect(json.passed).toBeNull();
		expect(json.lenz_score).toBeNull();
	});

	it('still passes only Accurate/True and Mostly accurate/True, and fails the rest', async () => {
		const verdicts: Array<[string, boolean | null]> = [
			['Accurate', true],
			['Mostly accurate', true],
			['True', true],
			['Mostly True', true],
			['Mixed', false],
			['Mostly inaccurate', false],
			['Inaccurate', false],
			['Mostly False', false],
			['False', false],
			['No Public Record', null],
		];
		for (const [verdict, passed] of verdicts) {
			const { output } = await runNode(
				{ operation: 'getVerification', verificationId: 'chk_np' },
				() => noRecordCheck(verdict),
			);
			expect((output[0].json as IDataObject).passed).toBe(passed);
		}
	});

	it('Assess: a row with this verdict has passed null', async () => {
		const { output } = await runNode({ operation: 'assess', text: 'x' }, () => noRecordCheck());
		const json = output[0].json as IDataObject;
		const rows = json.claims as IDataObject[];
		expect(rows[0].passed).toBeNull();
		expect(rows[0].verdict).toBe('No Public Record');
	});

	describe('a review', () => {
		const review = (result: string): IDataObject => ({
			review_id: 'rev_1',
			status: 'completed',
			result,
			findings: [{ index: 0, verifier: 'fact', statement: 'A', status: 'completed', verdict: 'No Public Record', confidence: 'medium', triage: 'review' }],
		});

		it.each([1.2, 1.3])(
			'follows clean exactly as before on a version %s node, and passes the No Public Record finding row on',
			async (typeVersion) => {
				for (const [result, passed] of [
					['clean', true],
					['needs_review', false],
					['issues_found', false],
					['incomplete', false],
				] as const) {
					const { output } = await runNode(
						{ operation: 'getReview', reviewId: 'rev_1' },
						() => review(result),
						false,
						1,
						{ typeVersion },
					);
					const json = output[0].json as IDataObject;
					expect(json.passed).toBe(passed);
					expect((json.findings as IDataObject[])[0].verdict).toBe('No Public Record');
				}
			},
		);
	});

	describe('the collapsed failure codes', () => {
		const failed = (code: string, failure_class: string, retryable: boolean): IDataObject => ({
			status: 'failed',
			failure: { code, detail: `Stopped: ${code}`, failure_class, retryable },
		});

		it.each([
			['upstream_unavailable', 'upstream_unavailable', true],
			['internal', 'internal', false],
			['cancelled', 'cancelled', false],
		])(
			'%s is passed on as failure_reason with its class and retryable',
			async (code, cls, retryable) => {
				const { output } = await runNode(
					{ operation: 'verifyStatus', taskId: 'task_1' },
					() => failed(code, cls, retryable),
					false,
					1,
					{ typeVersion: 1.3 },
				);
				const json = output[0].json as IDataObject;
				expect(json.status).toBe('failed');
				expect(json.passed).toBeNull();
				expect(json.failure_reason).toBe(code);
				expect(json.failure_class).toBe(cls);
				expect(json.retryable).toBe(retryable);
				expect(json.not_a_claim).toBe(false);
			},
		);

		it('no_checkable_claim is still reported as not_a_claim, with not_a_claim true', async () => {
			const { output } = await runNode(
				{ operation: 'verifyStatus', taskId: 'task_1' },
				() => failed('no_checkable_claim', 'invalid_input', false),
				false,
				1,
				{ typeVersion: 1.3 },
			);
			const json = output[0].json as IDataObject;
			expect(json.failure_reason).toBe('not_a_claim');
			expect(json.not_a_claim).toBe(true);
		});
	});
});

describe('Lenz node - the collapsed failure codes and a quick No Public Record row', () => {
	const noRecordRow: IDataObject = {
		index: 0,
		verifier: 'fact',
		statement: 'The Smalltown council approved the bridge budget in 2019.',
		status: 'completed',
		verdict: 'No Public Record',
		confidence: 'medium',
		rationale: 'Nothing the reviewers found records the vote.',
		fact: { sources: [] },
		failure: null,
	};
	const unavailableRow: IDataObject = {
		index: 1,
		verifier: 'fact',
		statement: 'B',
		status: 'failed',
		verdict: null,
		confidence: null,
		failure: {
			code: 'upstream_unavailable',
			detail: 'The check did not finish inside its time budget.',
			failure_class: 'upstream_unavailable',
			retryable: true,
		},
	};

	it.each([1.2, 1.3])(
		'Assess on a version %s node: a No Public Record row is passed null, beside a failed row that stays Error',
		async (typeVersion) => {
			const { output } = await runNode(
				{ operation: 'assess', text: 'x' },
				() => ({
					check_id: 'chk_npr',
					status: 'completed',
					language: 'en',
					findings: [
						noRecordRow,
						unavailableRow,
						{ index: 2, verifier: 'fact', statement: 'C', verdict: 'Accurate', confidence: 'high', status: 'completed' },
					],
				}),
				false,
				1,
				{ typeVersion },
			);
			const rows = (output[0].json as IDataObject).claims as IDataObject[];
			expect(rows[0].verdict).toBe('No Public Record');
			expect(rows[0].confidence).toBe('medium');
			expect(rows[0].passed).toBeNull();
			expect(rows[0].rationale).toBe('Nothing the reviewers found records the vote.');
			expect(rows[1].verdict).toBe('Error');
			expect(rows[1].confidence).toBe('low');
			expect(rows[2].passed).toBe(true);
			expect((output[0].json as IDataObject).not_a_claim).toBe(false);
		},
	);

	it('a failure that is not "nothing to check" is not flagged not_a_claim, whatever its code', async () => {
		for (const code of ['upstream_unavailable', 'internal', 'page_unreadable', 'cancelled']) {
			const { output } = await runNode(
				{ operation: 'assess', text: 'x' },
				() => ({
					check_id: 'chk_f',
					status: 'completed',
					findings: [{ index: 0, verifier: 'fact', statement: 'A', status: 'failed', verdict: null, failure: { code, failure_class: 'internal', retryable: false } }],
				}),
				false,
				1,
				{ typeVersion: 1.3 },
			);
			expect((output[0].json as IDataObject).not_a_claim).toBe(false);
		}
		for (const code of ['no_checkable_claim']) {
			const { output } = await runNode(
				{ operation: 'assess', text: 'x' },
				() => ({
					check_id: 'chk_nc',
					status: 'completed',
					findings: [{ index: 0, verifier: 'fact', statement: 'A', status: 'failed', verdict: null, failure: { code } }],
				}),
				false,
				1,
				{ typeVersion: 1.3 },
			);
			expect((output[0].json as IDataObject).not_a_claim).toBe(true);
		}
	});

	it('Extract: a 422 page_unreadable reaches the error output with its code and status', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'https://example.org/gone' },
			() => {
				throw apiError(422, {
					detail: 'The page at the link could not be read.',
					code: 'page_unreadable',
					hint: "Paste the page's text instead.",
				});
			},
			true,
			1,
			{ typeVersion: 1.3 },
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(422);
		expect(json.code).toBe('page_unreadable');
	});

	it('extract: a 502 internal reads as the older extraction_failed on a version 1.3 node', async () => {
		const { output } = await runNode(
			{ operation: 'extract', text: 'x' },
			(options) => {
				expect(options.url).toBe('/extract');
				throw apiError(502, { detail: 'Failed', code: 'internal' });
			},
			true,
			1,
			{ typeVersion: 1.3 },
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(502);
		expect(json.code).toBe('extraction_failed');
	});

	it('a 502 internal from another endpoint is left as it is', async () => {
		const { output } = await runNode(
			{ operation: 'getVerification', verificationId: 'ver_1' },
			() => {
				throw apiError(502, { detail: 'Failed', code: 'internal' });
			},
			true,
			1,
			{ typeVersion: 1.3 },
		);
		expect((output[0].json as IDataObject).code).toBe('internal');
	});

	it('Get Review: every failure code reads as the code it is, and nothing-to-check stays no_claim', async () => {
		const failed = (code: string): IDataObject => ({
			review_id: 'rev_1',
			status: 'failed',
			outcome: 'unchecked',
			summary: {},
			failure: { code, detail: 'd', failure_class: 'invalid_input', retryable: false },
			claims: [],
		});
		for (const [code, reason] of [
			['page_unreadable', 'page_unreadable'],
			['upstream_unavailable', 'upstream_unavailable'],
			['internal', 'internal'],
			['insufficient_credits', 'insufficient_credits'],
			['no_checkable_claim', 'no_claim'],
		]) {
			const { output } = await runNode(
				{ operation: 'getReview', reviewId: 'rev_1' },
				() => failed(code),
				false,
				1,
				{ typeVersion: 1.3 },
			);
			const failure = (output[0].json as IDataObject).failure as IDataObject;
			expect(failure.code).toBe(code);
			expect(failure.failure_reason).toBe(reason);
			expect((output[0].json as IDataObject).passed).toBeNull();
		}
	});

	describe('File upload and export (extractFile, reviewFile, exportReview)', () => {
		it('extract: uploads binary file to /extract/file with multipart body and normalized filename', async () => {
			const dummyDocx = Buffer.from('PK\x03\x04test-docx-content');
			let capturedOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'data',
					focus: 'financial figures',
					language: 'en',
				},
				(options) => {
					capturedOptions = options;
					return {
						status: 'ready',
						claim: 'Revenue was $10M.',
						identified_claims: ['Revenue was $10M.'],
					};
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyDocx, fileName: 'report.docx', mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document' } }],
			);

			expect(capturedOptions).toBeDefined();
			expect(capturedOptions!.method).toBe('POST');
			expect(capturedOptions!.url).toBe('/extract/file');
			expect(capturedOptions!.json).toBe(false);
			const headers = capturedOptions!.headers as IDataObject;
			expect(headers['Content-Type']).toMatch(/^multipart\/form-data; boundary=----LenzN8nBoundary/);
			expect(headers['Idempotency-Key']).toMatch(/^n8n:exec-1:/);

			const bodyBuffer = capturedOptions!.body as Buffer;
			const bodyString = bodyBuffer.toString('utf8');
			expect(bodyString).toContain('name="file"; filename="report.docx"');
			expect(bodyString).toContain('name="language"\r\n\r\nen');
			expect(bodyString).toContain('name="focus"\r\n\r\nfinancial figures');
			expect(bodyString).not.toContain('name="locate"');
			expect(bodyBuffer.includes(dummyDocx)).toBe(true);

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('ready');
			expect(json.identified_claims).toEqual(['Revenue was $10M.']);
			expect(json.not_a_claim).toBe(false);
		});

		it('extract: Locate Claims sends the multipart field locate as the string "true"', async () => {
			let capturedOptions: IHttpRequestOptions | undefined;
			const { output } = await runNode(
				{ operation: 'extract', inputSource: 'binary', binaryPropertyName: 'data', locate: true },
				(options) => {
					capturedOptions = options;
					return {
						status: 'ready',
						statements: [{ statement: 'Revenue was $10M.', positions: [{ start: null, end: null, text: 'Revenue was $10M.' }] }],
					};
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: Buffer.from('%PDF-1.7 test'), fileName: 'report.pdf', mimeType: 'application/pdf' } }],
			);
			const bodyString = (capturedOptions!.body as Buffer).toString('utf8');
			expect(bodyString).toContain('name="locate"\r\n\r\ntrue');
			// A file has no offsets to give: start and end are null, the passage is there.
			expect((output[0].json as IDataObject).locations).toEqual([
				{ statement: 'Revenue was $10M.', claim: 'Revenue was $10M.', positions: [{ start: null, end: null, text: 'Revenue was $10M.' }] },
			]);
		});

		it('extract: unnamed docx binary item defaults to upload.docx', async () => {
			const dummyDocx = Buffer.from('PK\x03\x04test');
			let capturedOptions: IHttpRequestOptions | undefined;

			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'data',
				},
				(options) => {
					capturedOptions = options;
					return { status: 'ready', identified_claims: [] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyDocx, mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document' } }],
			);

			const bodyString = (capturedOptions!.body as Buffer).toString('utf8');
			expect(bodyString).toContain('name="file"; filename="upload.docx"');
		});

		it('extract: saved workflow without inputSource defaults to text input', async () => {
			let capturedOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'extract',
					text: 'The sky is blue.',
				},
				(options) => {
					capturedOptions = options;
					return { status: 'ready', identified_claims: ['The sky is blue.'] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
			);

			expect(capturedOptions!.url).toBe('/extract');
			expect(capturedOptions!.body).toEqual({ text: 'The sky is blue.' });
			expect((output[0].json as IDataObject).identified_claims).toEqual(['The sky is blue.']);
		});

		it('reviewDraft: uploads binary file to /review/file and polls until complete', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 test pdf content');
			let submitOptions: IHttpRequestOptions | undefined;
			let pollOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'attachment',
					waitForCompletion: true,
					visibility: 'private',
					reviewOptions: {
						maxWaitSeconds: 300,
						webhookUrl: 'https://webhook.example/review',
					},
				},
				(options) => {
					if (options.method === 'POST' && options.url === '/review/file') {
						submitOptions = options;
						return { review_id: 'rev_file_1', status: 'queued' };
					}
					if (options.method === 'GET' && options.url === '/reviews/rev_file_1') {
						pollOptions = options;
						return {
							review_id: 'rev_file_1',
							status: 'completed',
							result: 'clean',
							findings: [],
						};
					}
					throw new Error(`Unexpected request: ${options.method} ${options.url}`);
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ attachment: { buffer: dummyPdf, fileName: 'paper.pdf', mimeType: 'application/pdf' } }],
			);

			expect(submitOptions).toBeDefined();
			expect(submitOptions!.url).toBe('/review/file');
			const bodyString = (submitOptions!.body as Buffer).toString('utf8');
			expect(bodyString).toContain('name="file"; filename="paper.pdf"');
			expect(bodyString).toContain('name="visibility"\r\n\r\nprivate');
			expect(bodyString).toContain('name="webhook_url"\r\n\r\nhttps://webhook.example/review');

			expect(pollOptions).toBeDefined();
			expect(pollOptions!.url).toBe('/reviews/rev_file_1');

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('completed');
			expect(json.result).toBe('clean');
			expect(json.passed).toBe(true);
		});

		it('reviewDraft: reuses idempotency key on review_in_flight (429) retry', async () => {
			const dummyDocx = Buffer.from('PK\x03\x04test');
			let attempts = 0;
			const keysSeen: string[] = [];

			await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					waitForCompletion: false,
				},
				(options) => {
					if (options.method === 'POST' && options.url === '/review/file') {
						attempts++;
						const key = (options.headers as IDataObject)['Idempotency-Key'] as string;
						keysSeen.push(key);
						if (attempts === 1) {
							throw apiError(429, { code: 'review_in_flight', retry_after_seconds: 1 });
						}
						return { review_id: 'rev_retry_1', status: 'queued' };
					}
					throw new Error(`Unexpected: ${options.method} ${options.url}`);
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyDocx, fileName: 'doc.docx' } }],
			);

			expect(attempts).toBe(2);
			expect(keysSeen).toHaveLength(2);
			expect(keysSeen[0]).toBe(keysSeen[1]);
			expect(keysSeen[0]).toMatch(/^n8n:exec-1:/);
		});

		it('refuses 0-byte binary file upload', async () => {
			const emptyBuffer = Buffer.alloc(0);

			await expect(
				runNode(
					{
						operation: 'extract',
						inputSource: 'binary',
					},
					noCall,
					false,
					1,
					{ typeVersion: 1.3 },
					[{ data: { buffer: emptyBuffer, fileName: 'empty.docx' } }],
				),
			).rejects.toThrow('Binary field "data" is empty (0 bytes)');
		});

		it('refuses binary file exceeding 10 MB limit', async () => {
			const oversizedBuffer = Buffer.alloc(10 * 1024 * 1024 + 1);

			await expect(
				runNode(
					{
						operation: 'extract',
						inputSource: 'binary',
					},
					noCall,
					false,
					1,
					{ typeVersion: 1.3 },
					[{ data: { buffer: oversizedBuffer, fileName: 'big.docx' } }],
				),
			).rejects.toThrow('exceeds the 10 MB (10,485,760 bytes) limit');
		});

		it('exportReview: downloads docx binary and returns binary data with filename and export source', async () => {
			const docxBytes = Buffer.from('PK\x03\x04word-document-content');
			let capturedOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'exportReview',
					reviewId: 'rev_123',
					binaryPropertyName: 'exportedDoc',
				},
				(options) => {
					capturedOptions = options;
					return {
						statusCode: 200,
						headers: {
							'content-disposition': 'attachment; filename="annotated-review.docx"',
							'x-lenz-export-source': 'original',
						},
						body: docxBytes,
					};
				},
				false,
				1,
				{ typeVersion: 1.3 },
			);

			expect(capturedOptions).toBeDefined();
			expect(capturedOptions!.method).toBe('GET');
			expect(capturedOptions!.url).toBe('/reviews/rev_123/export');
			expect(capturedOptions!.qs).toEqual({ format: 'docx' });
			expect(capturedOptions!.encoding).toBe('arraybuffer');
			expect(capturedOptions!.json).toBe(false);
			expect(capturedOptions!.returnFullResponse).toBe(true);

			const item = output[0];
			expect(item.json).toEqual({
				review_id: 'rev_123',
				format: 'docx',
				file_name: 'annotated-review.docx',
				export_source: 'original',
			});
			expect(item.binary).toBeDefined();
			expect(item.binary!.exportedDoc).toBeDefined();
			expect(item.binary!.exportedDoc.fileName).toBe('annotated-review.docx');
			expect(item.binary!.exportedDoc.mimeType).toBe(
				'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
			);
			expect(Buffer.from(item.binary!.exportedDoc.data, 'base64')).toEqual(docxBytes);
		});

		it('exportReview: handles 409 error with binary response body', async () => {
			const errorJson = JSON.stringify({
				detail: 'Review is still processing',
				code: 'not_ready',
			});
			const errorBuffer = Buffer.from(errorJson, 'utf8');

			const err = apiError(409, undefined, 'Conflict');
			(err as unknown as { context: { data: Buffer } }).context = { data: errorBuffer };

			const { output } = await runNode(
				{
					operation: 'exportReview',
					reviewId: 'rev_not_ready',
				},
				() => {
					throw err;
				},
				true,
				1,
				{ typeVersion: 1.3 },
			);

			// Under continueOnFail, error output is returned
			expect(output[0].json).toBeDefined();
			expect((output[0].json as IDataObject).code).toBe('not_ready');
		});

		it('exportReview: decodes binary error body properly in responseBodyOf', async () => {
			const err = apiError(409, { code: 'not_ready', detail: 'Still running' });
			// Simulate raw ArrayBuffer in error.body or context.data
			const rawBuf = Buffer.from(JSON.stringify({ code: 'not_ready', detail: 'Still running' }));
			(err as unknown as { context: { data: Buffer } }).context = { data: rawBuf };

			const { output } = await runNode(
				{
					operation: 'exportReview',
					reviewId: 'rev_not_ready_2',
				},
				() => {
					throw err;
				},
				true,
				1,
				{ typeVersion: 1.3 },
			);

			const json = output[0].json as IDataObject;
			expect(json.code).toBe('not_ready');
		});

		it.each([1.2, 1.3])(
			'exportReview: hydrates binary error body at typeVersion %s for thrown error description and continueOnFail output',
			async (typeVersion) => {
				const errorDetail = 'URL-sourced reviews cannot be exported as DOCX.';
				const errorBuf = Buffer.from(
					JSON.stringify({
						detail: errorDetail,
						code: 'not_exportable',
					}),
					'utf8',
				);

				const createErr = () => {
					const transport = Object.assign(new Error('Request failed with status code 400'), {
						statusCode: 400,
						response: { status: 400, data: errorBuf },
					});
					return new NodeApiError(
						{ name: 'Lenz', type: 'lenz', typeVersion, position: [0, 0] } as never,
						transport as never,
					);
				};

				// Thrown error has description populated from binary error body
				let thrownError: unknown;
				try {
					await runNode(
						{
							operation: 'exportReview',
							reviewId: 'rev_url_only',
						},
						() => {
							throw createErr();
						},
						false,
						1,
						{ typeVersion },
					);
				} catch (err) {
					thrownError = err;
				}

				expect(thrownError).toBeInstanceOf(NodeApiError);
				expect((thrownError as NodeApiError).description).toContain(errorDetail);

				// Under continueOnFail: true, output json has code and error populated
				const { output } = await runNode(
					{
						operation: 'exportReview',
						reviewId: 'rev_url_only',
					},
					() => {
						throw createErr();
					},
					true,
					1,
					{ typeVersion },
				);

				expect(output).toHaveLength(1);
				const json = output[0].json as IDataObject;
				expect(json.code).toBe('not_exportable');
				expect(typeof json.error).toBe('string');
				expect(json.error).toBeTruthy();
			},
		);

		it('generates different Idempotency-Key headers for two different file buffers on the same item index', async () => {
			const bufA = Buffer.from('PDF file content version 1');
			const bufB = Buffer.from('PDF file content version 2');
			let keyA: string | undefined;
			let keyB: string | undefined;

			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'file',
				},
				(options) => {
					keyA = (options.headers as IDataObject)?.['Idempotency-Key'] as string;
					return { status: 'ready', identified_claims: [] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ file: { buffer: bufA, fileName: 'doc.pdf', mimeType: 'application/pdf' } }],
			);

			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'file',
				},
				(options) => {
					keyB = (options.headers as IDataObject)?.['Idempotency-Key'] as string;
					return { status: 'ready', identified_claims: [] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ file: { buffer: bufB, fileName: 'doc.pdf', mimeType: 'application/pdf' } }],
			);

			expect(keyA).toBeDefined();
			expect(keyB).toBeDefined();
			expect(keyA).not.toEqual(keyB);
		});

		it('reviewDraft: sends top-level max_checks, suggest_edits, and supplied_sources (never escalate) in multipart form fields for binary upload', async () => {
			const dummyDocx = Buffer.from('PK\x03\x04test-review-binary');
			let capturedOptions: IHttpRequestOptions | undefined;

			await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'file',
					waitForCompletion: false,
					reviewOptions: {
						depth: 'deep',
						maxVerifications: 2,
						suggestEdits: true,
					},
					additionalFields: {
						supplied_sources: {
							sources: [
								{ url: 'https://example.com/source1', text: 'Supplied source content 1' },
							],
						},
					},
				},
				(options) => {
					capturedOptions = options;
					return { review_id: 'rev_multipart_opt', status: 'queued' };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ file: { buffer: dummyDocx, fileName: 'brief.docx', mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document' } }],
			);

			expect(capturedOptions).toBeDefined();
			expect(capturedOptions!.url).toBe('/review/file');
			const bodyString = (capturedOptions!.body as Buffer).toString('utf8');

			expect(bodyString).not.toContain('name="escalate"');
			expect(bodyString).toContain('name="max_checks"\r\n\r\n30');
			expect(bodyString).toContain('name="suggest_edits"\r\n\r\ntrue');

			expect(bodyString).toContain('name="supplied_sources"');
			expect(bodyString).toContain(
				JSON.stringify([{ text: 'Supplied source content 1', url: 'https://example.com/source1' }]),
			);
		});

		it('normalizeUploadFile: correctly handles export.tmp with docx MIME and application/octet-stream with no filename', async () => {
			const docxMime = 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
			const res1 = normalizeUploadFile('export.tmp', docxMime);
			expect(res1.filename).toBe('export.tmp.docx');
			expect(res1.contentType).toBe(docxMime);

			const res2 = normalizeUploadFile(undefined, 'application/octet-stream');
			expect(res2.filename).toBe('upload');
			expect(res2.contentType).toBe('application/octet-stream');

			let capturedOptions: IHttpRequestOptions | undefined;
			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'file',
				},
				(options) => {
					capturedOptions = options;
					return { status: 'ready', identified_claims: [] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ file: { buffer: Buffer.from('test-tmp'), fileName: 'export.tmp', mimeType: docxMime } }],
			);

			const bodyStr = (capturedOptions!.body as Buffer).toString('utf8');
			expect(bodyStr).toContain('filename="export.tmp.docx"');
		});

		it('normalizeUploadFile: correctly handles audio extensions, MIME aliases, and webm normalization', () => {
			// Extension to MIME
			expect(normalizeUploadFile('speech.mp3')).toEqual({ filename: 'speech.mp3', contentType: 'audio/mpeg' });
			expect(normalizeUploadFile('speech.m4a')).toEqual({ filename: 'speech.m4a', contentType: 'audio/mp4' });
			expect(normalizeUploadFile('speech.wav')).toEqual({ filename: 'speech.wav', contentType: 'audio/wav' });
			expect(normalizeUploadFile('speech.ogg')).toEqual({ filename: 'speech.ogg', contentType: 'audio/ogg' });
			expect(normalizeUploadFile('speech.webm')).toEqual({ filename: 'speech.webm', contentType: 'audio/webm' });

			// MIME to Extension & Aliases
			expect(normalizeUploadFile('recording', 'audio/mpeg')).toEqual({ filename: 'recording.mp3', contentType: 'audio/mpeg' });
			expect(normalizeUploadFile('recording', 'audio/mp3')).toEqual({ filename: 'recording.mp3', contentType: 'audio/mp3' });
			expect(normalizeUploadFile('recording', 'audio/mp4')).toEqual({ filename: 'recording.m4a', contentType: 'audio/mp4' });
			expect(normalizeUploadFile('recording', 'audio/x-m4a')).toEqual({ filename: 'recording.m4a', contentType: 'audio/x-m4a' });
			expect(normalizeUploadFile('recording', 'audio/m4a')).toEqual({ filename: 'recording.m4a', contentType: 'audio/m4a' });
			expect(normalizeUploadFile('recording', 'audio/wav')).toEqual({ filename: 'recording.wav', contentType: 'audio/wav' });
			expect(normalizeUploadFile('recording', 'audio/x-wav')).toEqual({ filename: 'recording.wav', contentType: 'audio/x-wav' });
			expect(normalizeUploadFile('recording', 'audio/wave')).toEqual({ filename: 'recording.wav', contentType: 'audio/wave' });
			expect(normalizeUploadFile('recording', 'audio/ogg')).toEqual({ filename: 'recording.ogg', contentType: 'audio/ogg' });
			expect(normalizeUploadFile('recording', 'application/ogg')).toEqual({ filename: 'recording.ogg', contentType: 'application/ogg' });
			expect(normalizeUploadFile('recording', 'audio/webm')).toEqual({ filename: 'recording.webm', contentType: 'audio/webm' });

			// .webm with video/webm normalization
			expect(normalizeUploadFile('interview.webm', 'video/webm')).toEqual({
				filename: 'interview.webm',
				contentType: 'audio/webm',
			});
		});

		it.each([
			{ ext: '.mp3', mime: 'audio/mpeg', fileName: 'audio.mp3' },
			{ ext: '.m4a', mime: 'audio/mp4', fileName: 'audio.m4a' },
			{ ext: '.wav', mime: 'audio/wav', fileName: 'audio.wav' },
			{ ext: '.ogg', mime: 'audio/ogg', fileName: 'audio.ogg' },
			{ ext: '.webm', mime: 'audio/webm', fileName: 'audio.webm' },
			{ ext: '.m4a', mime: 'audio/x-m4a', fileName: 'audio.m4a' },
			{ ext: '.wav', mime: 'audio/x-wav', fileName: 'audio.wav' },
			{ ext: '.webm', mime: 'video/webm', fileName: 'audio.webm', expectedMime: 'audio/webm' },
		])('extract: uploads audio binary item $ext ($mime) to /extract/file with correct content-type', async ({ fileName, mime, expectedMime }) => {
			const dummyAudio = Buffer.from('dummy-audio-bytes');
			let capturedOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'data',
				},
				(options) => {
					capturedOptions = options;
					return { status: 'ready', identified_claims: ['Claim from audio'] };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyAudio, fileName, mimeType: mime } }],
			);

			expect(capturedOptions).toBeDefined();
			expect(capturedOptions!.url).toBe('/extract/file');
			const bodyString = (capturedOptions!.body as Buffer).toString('utf8');
			expect(bodyString).toContain(`filename="${fileName}"`);
			expect(bodyString).toContain(`Content-Type: ${expectedMime || mime}`);

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('ready');
			expect(json.identified_claims).toEqual(['Claim from audio']);
		});

		it.each([
			{ ext: '.mp3', mime: 'audio/mpeg', fileName: 'interview.mp3' },
			{ ext: '.m4a', mime: 'audio/mp4', fileName: 'interview.m4a' },
			{ ext: '.wav', mime: 'audio/wav', fileName: 'interview.wav' },
			{ ext: '.ogg', mime: 'audio/ogg', fileName: 'interview.ogg' },
			{ ext: '.webm', mime: 'audio/webm', fileName: 'interview.webm' },
			{ ext: '.webm', mime: 'video/webm', fileName: 'interview.webm', expectedMime: 'audio/webm' },
		])('reviewDraft: uploads audio binary item $ext ($mime) to /review/file and polls until complete', async ({ fileName, mime, expectedMime }) => {
			const dummyAudio = Buffer.from('dummy-audio-bytes');
			let submitOptions: IHttpRequestOptions | undefined;
			let pollOptions: IHttpRequestOptions | undefined;

			const { output } = await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'data',
					waitForCompletion: true,
				},
				(options) => {
					if (options.method === 'POST' && options.url === '/review/file') {
						submitOptions = options;
						return { review_id: 'rev_audio_1', status: 'queued' };
					}
					if (options.method === 'GET' && options.url === '/reviews/rev_audio_1') {
						pollOptions = options;
						return {
							review_id: 'rev_audio_1',
							status: 'completed',
							outcome: 'clean',
							issues: [],
						};
					}
					throw new Error(`Unexpected request: ${options.method} ${options.url}`);
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyAudio, fileName, mimeType: mime } }],
			);

			expect(submitOptions).toBeDefined();
			expect(submitOptions!.url).toBe('/review/file');
			const bodyString = (submitOptions!.body as Buffer).toString('utf8');
			expect(bodyString).toContain(`filename="${fileName}"`);
			expect(bodyString).toContain(`Content-Type: ${expectedMime || mime}`);

			expect(pollOptions).toBeDefined();
			expect(pollOptions!.url).toBe('/reviews/rev_audio_1');

			const json = output[0].json as IDataObject;
			expect(json.status).toBe('completed');
			expect(json.outcome).toBe('clean');
		});

		it('extract: blank text with invalid >300-char focus returns empty_input skipped instead of throwing', async () => {
			const longFocus = 'x'.repeat(305);
			const { output } = await runNode(
				{
					operation: 'extract',
					inputSource: 'text',
					text: '   ',
					focus: longFocus,
				},
				() => {
					throw new Error('Should not be called');
				},
				false,
				1,
				{ typeVersion: 1.3 },
			);

			expect(output).toHaveLength(1);
			expect(output[0].json).toEqual({
				skipped: true,
				reason: 'empty_input',
			});
		});

		it('reviewDraft: blank draft with invalid reviewOptions returns empty_input skipped instead of throwing', async () => {
			const { output } = await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'text',
					draft: '',
					reviewOptions: {
						maxWaitSeconds: 'invalid-non-number',
					},
				},
				() => {
					throw new Error('Should not be called');
				},
				false,
				1,
				{ typeVersion: 1.3 },
			);

			expect(output).toHaveLength(1);
			expect(output[0].json).toEqual({
				skipped: true,
				reason: 'empty_input',
			});
		});

		it('exportReview: throws NodeOperationError when export response body is empty (0 bytes)', async () => {
			await expect(
				runNode(
					{
						operation: 'exportReview',
						reviewId: 'rev_empty_export',
					},
					() => ({
						statusCode: 200,
						headers: {
							'content-disposition': 'attachment; filename="empty.docx"',
						},
						body: Buffer.from([]),
					}),
					false,
					1,
					{ typeVersion: 1.3 },
				),
			).rejects.toThrow('Lenz returned an empty document export.');
		});

		it('extract & reviewDraft: sends start_page and end_page on PDF binary uploads and rejects non-PDF or invalid ranges', async () => {
			const dummyPdf = Buffer.from('%PDF-1.4 fake pdf');
			const dummyDocx = Buffer.from('PK\x03\x04fake docx');
			let extractSubmit: IHttpRequestOptions | undefined;
			let reviewSubmit: IHttpRequestOptions | undefined;

			await runNode(
				{
					operation: 'extract',
					inputSource: 'binary',
					binaryPropertyName: 'data',
					startPage: 2,
					endPage: 6,
				},
				(options) => {
					extractSubmit = options;
					return { status: 'ready', claims: [], identified_claims: [], language: 'en' };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyPdf, fileName: 'paper.pdf', mimeType: 'application/pdf' } }],
			);
			const extractBody = (extractSubmit!.body as Buffer).toString('utf8');
			expect(extractBody).toContain('name="start_page"\r\n\r\n2');
			expect(extractBody).toContain('name="end_page"\r\n\r\n6');

			await runNode(
				{
					operation: 'reviewDraft',
					inputSource: 'binary',
					binaryPropertyName: 'data',
					waitForCompletion: false,
					startPage: 3,
					endPage: 8,
				},
				(options) => {
					reviewSubmit = options;
					return { review_id: 'rev_pdf_range', status: 'queued' };
				},
				false,
				1,
				{ typeVersion: 1.3 },
				[{ data: { buffer: dummyPdf, fileName: 'paper.pdf', mimeType: 'application/pdf' } }],
			);
			const reviewBody = (reviewSubmit!.body as Buffer).toString('utf8');
			expect(reviewBody).toContain('name="start_page"\r\n\r\n3');
			expect(reviewBody).toContain('name="end_page"\r\n\r\n8');

			await expect(
				runNode(
					{
						operation: 'reviewDraft',
						inputSource: 'binary',
						binaryPropertyName: 'data',
						startPage: 1,
						endPage: 3,
					},
					noCall,
					false,
					1,
					{ typeVersion: 1.3 },
					[{ data: { buffer: dummyDocx, fileName: 'report.docx', mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document' } }],
				),
			).rejects.toThrow('only supported for PDF (.pdf) files');

			await expect(
				runNode(
					{
						operation: 'extract',
						inputSource: 'binary',
						binaryPropertyName: 'data',
						startPage: 10,
						endPage: 3,
					},
					noCall,
					false,
					1,
					{ typeVersion: 1.3 },
					[{ data: { buffer: dummyPdf, fileName: 'paper.pdf', mimeType: 'application/pdf' } }],
				),
			).rejects.toThrow('Start Page (PDF) must be less than or equal to End Page (PDF)');
		});
	});
});

describe('Cancel operations', () => {
	it('Cancel Verification POSTs to /checks/{id}/cancel with no body or Idempotency-Key and returns the answer', async () => {
		const { calls, output } = await runNode({ operation: 'cancelVerification', taskId: ' chk_1 ' }, () => ({
			check_id: 'chk_1',
			status: 'cancelled',
		}));
		expect(calls).toHaveLength(1);
		expect(calls[0].method).toBe('POST');
		expect(String(calls[0].url)).toMatch(/\/checks\/chk_1\/cancel$/);
		expect(calls[0].body).toBeUndefined();
		expect(JSON.stringify(calls[0].headers ?? {})).not.toMatch(/Idempotency-Key/i);
		expect(output[0].json).toMatchObject({ check_id: 'chk_1', task_id: 'chk_1', cancelled: true, status: 'cancelled' });
	});

	it('Cancel Verification passes through a run that finished first', async () => {
		const { output } = await runNode({ operation: 'cancelVerification', taskId: 'chk_2' }, () => ({
			check_id: 'chk_2',
			status: 'completed',
			result: 'clean',
		}));
		expect(output[0].json).toMatchObject({ cancelled: false, status: 'completed', passed: true });
	});

	it('Cancel Verification on a review deep check names Cancel (Review resource)', async () => {
		const ctx = createContext({ operation: 'cancelVerification', taskId: 'task_3' }, () => {
			throw apiError(409, { code: 'use_review_cancel', detail: 'part of a review' });
		});
		const err = await new Lenz().execute.call(ctx.ctx).catch((e: Error) => e);
		expect((err as Error).message).toMatch(/belongs to a review/);
		expect((err as { description?: string }).description ?? '').toMatch(/Use Cancel \(Review resource\)/);
	});

	it.each([
		['cancelReview', { reviewId: 'rev_1' }, /\/reviews\/rev_1\/cancel$/],
		['cancelCitationCheck', { citecheckId: 'cc_1' }, /\/checks\/cc_1\/cancel$/],
	])('%s POSTs to its canonical cancel path and adds passed like the Get operation', async (operation, ids, path) => {
		const { calls, output } = await runNode({ operation, ...ids }, () => ({ status: 'cancelled' }));
		expect(calls).toHaveLength(1);
		expect(calls[0].method).toBe('POST');
		expect(String(calls[0].url)).toMatch(path);
		expect(JSON.stringify(calls[0].headers ?? {})).not.toMatch(/Idempotency-Key/i);
		expect(output[0].json).toMatchObject({ status: 'cancelled', passed: null });
	});

	it('cancelCitationCheck falls back to POST /reviews/{id}/cancel on 404', async () => {
		const { calls, output } = await runNode(
			{ operation: 'cancelCitationCheck', citecheckId: 'rev_cit' },
			(options) => {
				if (options.url === '/checks/rev_cit/cancel') {
					throw apiError(404, { code: 'not_found', detail: 'Check not found.' });
				}
				return { review_id: 'rev_cit', status: 'cancelled' };
			},
		);
		expect(calls.map((c) => c.url)).toEqual(['/checks/rev_cit/cancel', '/reviews/rev_cit/cancel']);
		expect(output[0].json).toMatchObject({ status: 'cancelled', passed: null, citecheck_id: 'rev_cit' });
	});

	it.each([
		['clean', true],
		['issues_found', false],
	])('Cancel Review on a review that finished first (%s) keeps its passed: %p', async (result, passed) => {
		const { output } = await runNode({ operation: 'cancelReview', reviewId: 'rev_1' }, () => ({
			status: 'completed',
			result,
		}));
		expect(output[0].json).toMatchObject({ status: 'completed', passed });
	});

	it.each([
		['reviewDraft', { draft: 'x' }, { review_id: 'rev_1', status: 'queued' }],
		['checkCitations', { citationInput: 'text', citationText: 'See [1].' }, { review_id: 'rev_cc1', status: 'queued' }],
	])('%s stops waiting when the job is cancelled elsewhere instead of timing out', async (operation, params, accepted) => {
		let polls = 0;
		const { output } = await runNode({ operation, ...params }, (options) => {
			if (options.method === 'POST') return accepted;
			polls += 1;
			return { ...accepted, status: 'cancelled' };
		});
		expect(polls).toBe(1);
		expect(output[0].json).toMatchObject({ status: 'cancelled', passed: null });
	});

	it('Verify at node version 1.4 stops waiting on a check cancelled elsewhere, and Get Status reports it as cancelled', async () => {
		let polls = 0;
		const { output } = await runNode(
			{ operation: 'verify', claim: 'Some claim' },
			(options) => {
				if (options.url === '/check') return { check_id: 'chk_9', status: 'queued' };
				polls += 1;
				return { check_id: 'chk_9', status: 'cancelled' };
			},
			false,
			1,
			{ typeVersion: 1.4 },
		);
		expect(polls).toBe(1);
		expect(output[0].json).toMatchObject({ status: 'cancelled', passed: null, task_id: 'chk_9', check_id: 'chk_9' });

		const status = await runNode(
			{ operation: 'verifyStatus', taskId: 'chk_9' },
			() => ({ check_id: 'chk_9', status: 'cancelled' }),
			false,
			1,
			{ typeVersion: 1.4 },
		);
		expect(status.output[0].json).toMatchObject({
			status: 'cancelled',
			passed: null,
			failure_class: 'cancelled',
			failure_reason: 'cancelled',
			retryable: false,
		});
		expect(String((status.output[0].json as IDataObject).message)).toMatch(/not charged/);
	});

	it.each([1, 1.1, 1.2, 1.3])(
		'Verify and Get Status at node version %s report a cancelled check as failed with class cancelled',
		async (typeVersion) => {
			const expected = {
				status: 'failed',
				passed: null,
				task_id: 'chk_9',
				check_id: 'chk_9',
				failure_reason: 'cancelled',
				failure_class: 'cancelled',
				retryable: false,
				message: 'Verification failed: The check was cancelled.',
				not_a_claim: false,
			};
			const verify = await runNode(
				{ operation: 'verify', claim: 'Some claim' },
				(options) => (options.url === '/check' ? { check_id: 'chk_9', status: 'queued' } : { check_id: 'chk_9', status: 'cancelled' }),
				false,
				1,
				{ typeVersion },
			);
			expect(verify.output[0].json).toEqual(expected);
			const status = await runNode({ operation: 'verifyStatus', taskId: 'chk_9' }, () => ({ check_id: 'chk_9', status: 'cancelled' }), false, 1, {
				typeVersion,
			});
			expect(status.output[0].json).toEqual(expected);
		},
	);

	it.each([
		[1.4, { status: 'cancelled', failure_class: 'cancelled', retryable: false }],
		[1.3, { status: 'failed', failure_class: 'cancelled', retryable: false }],
	])('a cancelled task at node version %s keeps its cancel fields when the API sends nulls', async (typeVersion, expected) => {
		const failure = { code: 'cancelled', failure_class: null, retryable: null, detail: null };
		const { output } = await runNode({ operation: 'verifyStatus', taskId: 't' }, () => ({ status: 'cancelled', failure }), false, 1, {
			typeVersion,
		});
		expect(output[0].json).toMatchObject({ ...expected, failure_reason: 'cancelled' });
		expect(String(output[0].json.message)).not.toMatch(/null/);
		expect(String(output[0].json.message)).toMatch(/cancelled/);
	});

	it('a cancelled task keeps the failure details the API sends', async () => {
		const failure = { code: 'cancelled', failure_class: 'cancelled', retryable: false, detail: 'Cancelled with its review.' };
		const v14 = await runNode({ operation: 'verifyStatus', taskId: 't' }, () => ({ status: 'cancelled', failure }), false, 1, {
			typeVersion: 1.4,
		});
		expect(v14.output[0].json).toMatchObject({ status: 'cancelled', message: 'Cancelled with its review.' });
		const v13 = await runNode({ operation: 'verifyStatus', taskId: 't' }, () => ({ status: 'cancelled', failure }), false, 1, {
			typeVersion: 1.3,
		});
		expect(v13.output[0].json).toMatchObject({ status: 'failed', message: 'Verification failed: Cancelled with its review.' });
	});

	it('puts the use_review_cancel guidance on the continueOnFail error item', async () => {
		const { output } = await runNode(
			{ operation: 'cancelVerification', taskId: 'task_3' },
			() => {
				throw apiError(409, { code: 'use_review_cancel', detail: 'part of a review' });
			},
			true,
		);
		const json = output[0].json as IDataObject;
		expect(json.status_code).toBe(409);
		expect(json.code).toBe('use_review_cancel');
		expect(String(json.error_description)).toMatch(/Use Cancel \(Review resource\)/);
	});

	it('names the review to cancel when the use_review_cancel 409 carries its ID', async () => {
		const { output } = await runNode(
			{ operation: 'cancelVerification', taskId: 'task_3' },
			() => {
				throw apiError(409, { code: 'use_review_cancel', detail: 'part of a review', review_id: 'rev_7' });
			},
			true,
		);
		const json = output[0].json as IDataObject;
		expect(json.review_id).toBe('rev_7');
		expect(String(json.error_description)).toMatch(/review_id rev_7/);
	});

	it.each([
		['cancelVerification', { taskId: '  ' }],
		['cancelReview', { reviewId: '' }],
		['cancelCitationCheck', { citecheckId: '' }],
	])('%s skips an empty ID without calling Lenz', async (operation, ids) => {
		const { calls, output } = await runNode({ operation, ...ids }, noCall);
		expect(calls).toHaveLength(0);
		expect(output[0].json).toEqual({ skipped: true, reason: 'empty_input' });
	});
});

describe('Lenz node - canonical check, certificate, and review verifiers capabilities', () => {
	it('listChecks paginates with returnAll and honours limit and filters', async () => {
		const page1 = Array.from({ length: 100 }, (_, i) => ({
			check_id: `chk_${i}`,
			verifier: 'fact',
			status: 'completed',
			result: 'clean',
		}));
		const page2 = Array.from({ length: 20 }, (_, i) => ({
			check_id: `chk_${100 + i}`,
			verifier: 'fact',
			status: 'completed',
			result: 'issues_found',
		}));
		const { calls, output } = await runNode(
			{
				operation: 'listChecks',
				returnAll: true,
				checkFilters: { verifier: 'fact', status: 'completed', reviewId: 'rev_1', createdAfter: '2026-10-01T00:00:00Z' },
			},
			(options) => {
				const page = (options.qs as IDataObject).page as number;
				return { items: page === 1 ? page1 : page2, total: 120, page, page_size: 100 };
			},
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(calls).toHaveLength(2);
		expect(calls[0].url).toBe('/checks');
		expect(calls[0].qs).toMatchObject({
			page: 1,
			page_size: 100,
			verifier: 'fact',
			status: 'completed',
			review_id: 'rev_1',
			created_after: '2026-10-01T00:00:00Z',
		});
		expect(output).toHaveLength(120);
		expect(output[0].json.passed).toBe(true);
		expect(output[100].json.passed).toBe(false);
	});

	it('listCertificates paginates with returnAll and honours limit and filters', async () => {
		const all = Array.from({ length: 130 }, (_, i) => ({
			certificate_id: `cert_${i}`,
			status: 'covered',
			verdict: 'Accurate',
		}));
		const { calls, output } = await runNode(
			{
				operation: 'listCertificates',
				limit: 120,
				certificateFilters: { status: 'covered', reviewId: 'rev_1', checkId: 'chk_1', createdAfter: '2026-10-01T00:00:00Z' },
			},
			(options) => {
				const { page, page_size } = options.qs as { page: number; page_size: number };
				const start = (page - 1) * page_size;
				return { items: all.slice(start, start + page_size), total: all.length, page, page_size };
			},
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(calls).toHaveLength(2);
		expect(calls[0].url).toBe('/certificates');
		expect(output).toHaveLength(120);
		expect(output[0].json).toEqual({ certificate_id: 'cert_0', status: 'covered', verdict: 'Accurate' });
		expect(output[119].json).toEqual({ certificate_id: 'cert_119', status: 'covered', verdict: 'Accurate' });
	});

	it('reviewDraft validates verifiers on v2 and omits verifiers when empty', async () => {
		const omitRun = await runNode(
			{ operation: 'reviewDraft', draft: 'Draft.', waitForCompletion: false, reviewOptions: { verifiers: [] } },
			() => ({ review_id: 'rev_all', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(omitRun.calls[0].body).not.toHaveProperty('verifiers');

		const csvRun = await runNode(
			{ operation: 'reviewDraft', draft: 'Draft.', waitForCompletion: false, reviewOptions: { verifiers: 'logic, fact, logic' } },
			() => ({ review_id: 'rev_csv', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect((csvRun.calls[0].body as IDataObject).verifiers).toEqual(['fact', 'logic']);

		await expect(
			runNode(
				{ operation: 'reviewDraft', draft: 'Draft.', waitForCompletion: false, reviewOptions: { verifiers: ['bogus'] } },
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Invalid Verifiers value/);

		await expect(
			runNode(
				{ operation: 'reviewDraft', draft: 'Draft.', waitForCompletion: false, reviewOptions: { verifiers: 123 } },
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Verifiers must be a list/);
	});

	it('getCitationCheck and cancelCitationCheck derive legacy citation keys and propagate non-404 fallback errors', async () => {
		const richCheck = await runNode(
			{ operation: 'getCitationCheck', citecheckId: 'chk_rich' },
			() => ({
				check_id: 'chk_rich',
				verifier: 'citation',
				status: 'completed',
				result: 'issues_found',
				stats: { completed: 2, failed: 0, unchecked: 1 },
				warnings: [{ code: 'limit_exceeded', verifier: 'citation' }],
				unchecked: [{ verifier: 'citation', index: 2, statement: 'Extra', citation: 'https://x.example' }],
				findings: [
					{
						index: 0,
						verifier: 'citation',
						status: 'completed',
						triage: 'ok',
						statement: 'A',
						verdict: 'Supported',
						rationale: 'Page supports A.',
						citation: { reference: 'Ref A', cited_url: 'https://a.example', page_title: 'Page A' },
					},
					{
						index: 1,
						verifier: 'citation',
						status: 'completed',
						triage: 'fix',
						statement: 'B',
						verdict: 'Contradicted',
						rationale: 'Page contradicts B.',
						citation: { reference: 'Ref B', cited_url: 'https://b.example', reason: 'contradicted' },
					},
				],
			}),
		);
		expect(richCheck.output[0].json).toMatchObject({
			passed: false,
			citecheck_id: 'chk_rich',
			outcome: 'issues_found',
			summary: {
				citations_found: 3,
				citations_selected: 2,
				citation_limit_exceeded: true,
				citation_limit_reached: true,
				citation_checks: { checked: 2, unchecked: 1, failed: 0 },
				citation_issues: 1,
			},
		});
		const legacyCitations = richCheck.output[0].json.citations as IDataObject[];
		const legacyIssues = richCheck.output[0].json.citation_issues as IDataObject[];
		expect(legacyCitations).toHaveLength(2);
		expect((legacyCitations[0].check as IDataObject).rationale).toBe('Page supports A.');
		expect(legacyCitations[0].cited_url).toBe('https://a.example');
		expect(legacyIssues).toHaveLength(1);
		expect(legacyIssues[0].citation_index).toBe(1);
		expect((legacyIssues[0].check as IDataObject).rationale).toBe('Page contradicts B.');

		// When /checks/{id} returns 404 and /reviews/{id} fails with 503, preserve the 503 (not the 404)
		const fallback503Get = await runNode(
			{ operation: 'getCitationCheck', citecheckId: 'rev_busy' },
			(opts) => {
				if (opts.url === '/checks/rev_busy') throw apiError(404, { code: 'not_found', detail: 'Not found' });
				throw apiError(503, { code: 'capacity', detail: 'Busy', retry_after: 45 });
			},
			true,
		);
		expect(fallback503Get.output[0].json).toMatchObject({ status_code: 503, code: 'capacity', retry_after: 45 });

		const fallback429Cancel = await runNode(
			{ operation: 'cancelCitationCheck', citecheckId: 'rev_rate' },
			(opts) => {
				if (opts.url === '/checks/rev_rate/cancel') throw apiError(404, { code: 'not_found', detail: 'Not found' });
				throw apiError(429, { code: 'rate_limited', detail: 'Slow down', retry_after: 30 });
			},
			true,
		);
		expect(fallback429Cancel.output[0].json).toMatchObject({ status_code: 429, code: 'rate_limited', retry_after: 30 });

		await expect(
			runNode({ operation: 'getCitationCheck', citecheckId: 'chk_500' }, () => {
				throw apiError(500, { detail: 'Server error' });
			}),
		).rejects.toThrow(NodeApiError);

		await expect(
			runNode({ operation: 'getCitationCheck', citecheckId: 'missing' }, () => {
				throw apiError(404, { code: 'not_found', detail: 'Not found' });
			}),
		).rejects.toThrow(NodeApiError);

		await expect(
			runNode({ operation: 'cancelCitationCheck', citecheckId: 'chk_500' }, () => {
				throw apiError(500, { detail: 'Server error' });
			}),
		).rejects.toThrow(NodeApiError);

		await expect(
			runNode({ operation: 'cancelCitationCheck', citecheckId: 'missing' }, () => {
				throw apiError(404, { code: 'not_found', detail: 'Not found' });
			}),
		).rejects.toThrow(NodeApiError);
	});
});

// The codex tells n8n which node version it describes. Nothing else ties the
// two together, so a new node version without a codex update fails here.
describe('Lenz node - codex file', () => {
	// eslint-disable-next-line @typescript-eslint/no-require-imports
	const codex = require('../Lenz.node.json') as { node: string; nodeVersion: string; categories: string[] };

	it('names the highest node version and the package node type', () => {
		const versions = new Lenz().description.version as number[];
		expect(codex.nodeVersion).toBe(String(Math.max(...versions)));
		expect(codex.node).toBe(`${packageJson.name}.${new Lenz().description.name}`);
	});

	it('uses only the Development category', () => {
		expect(codex.categories).toEqual(['Development']);
	});
});

describe('Lenz node - Unified Verifiers & Findings (version 2)', () => {
	it('isPassingVerdict maps unified accuracy and citation labels alongside legacy labels', () => {
		expect(isPassingVerdict('Accurate')).toBe(true);
		expect(isPassingVerdict('Mostly accurate')).toBe(true);
		expect(isPassingVerdict('True')).toBe(true);
		expect(isPassingVerdict('Mostly True')).toBe(true);
		expect(isPassingVerdict('Supported')).toBe(true);

		expect(isPassingVerdict('Mixed')).toBe(false);
		expect(isPassingVerdict('Mostly inaccurate')).toBe(false);
		expect(isPassingVerdict('Inaccurate')).toBe(false);
		expect(isPassingVerdict('Mostly False')).toBe(false);
		expect(isPassingVerdict('False')).toBe(false);
		expect(isPassingVerdict('Partly supported')).toBe(false);
		expect(isPassingVerdict('Contradicted')).toBe(false);
		expect(isPassingVerdict('Unsupported')).toBe(false);

		expect(isPassingVerdict('No Public Record')).toBeNull();
		expect(isPassingVerdict('Not checked')).toBeNull();
		expect(isPassingVerdict(undefined)).toBeNull();
	});

	it('fillExtractOutputKeys supports 2026-10-11 statements[] while keeping backward-compatible claim keys', () => {
		const body: IDataObject = {
			status: 'ok',
			statements: [
				{ statement: 'Revenue grew 12% in 2024.', positions: [{ start: 0, end: 25, passage: 'Revenue grew 12% in 2024.' }] },
				{ statement: 'Headcount reached 500.', positions: [{ start: 26, end: 48, passage: 'Headcount reached 500.' }] },
			],
		};
		fillExtractOutputKeys(body, true);
		expect(body.statement).toBe('Revenue grew 12% in 2024.');
		expect(body.claim).toBe('Revenue grew 12% in 2024.');
		expect(body.identified_claims).toEqual(['Revenue grew 12% in 2024.', 'Headcount reached 500.']);
		expect(body.candidate_claims).toEqual([]);
		expect(body.locations).toEqual([
			{
				statement: 'Revenue grew 12% in 2024.',
				claim: 'Revenue grew 12% in 2024.',
				positions: [{ start: 0, end: 25, passage: 'Revenue grew 12% in 2024.' }],
			},
			{
				statement: 'Headcount reached 500.',
				claim: 'Headcount reached 500.',
				positions: [{ start: 26, end: 48, passage: 'Headcount reached 500.' }],
			},
		]);
	});

	it('fillReviewOutputKeys preserves findings[] and fills failure_reason on finding failures without crashing when claims[] is absent', () => {
		const body: IDataObject = {
			review_id: 'rev_u1',
			status: 'completed',
			outcome: 'issues_found',
			summary: {
				verifiers: {
					fact: { quick_completed: 2, deep_completed: 1 },
					citation: { checked: 1, unchecked: 0, failed: 0 },
				},
				findings_total: 2,
				issues_found: 1,
				unchecked_statements: 1,
				unchecked_citations: 0,
				citations_skipped: null,
				input_truncated: false,
			},
			findings: [
				{
					index: 0,
					verifier: 'fact',
					statement: 'The EU AI Act entered into force in March 2024.',
					status: 'completed',
					verdict: 'Inaccurate',
					confidence: 'high',
					is_issue: true,
					rationale: 'Entered into force 1 August 2024.',
					failure: null,
				},
				{
					index: 1,
					verifier: 'fact',
					statement: 'Hello world',
					status: 'failed',
					verdict: null,
					confidence: null,
					is_issue: false,
					rationale: null,
					failure: {
						code: 'no_checkable_claim',
						detail: 'Not a checkable statement.',
						failure_class: 'invalid_input',
						retryable: false,
					},
				},
			],
		};
		const filled = fillReviewOutputKeys(body);
		expect(Array.isArray(filled.findings)).toBe(true);
		const findings = filled.findings as IDataObject[];
		expect((findings[1].failure as IDataObject).failure_reason).toBe('no_claim');
	});

	it('check operation submits POST /check, polls GET /checks/{check_id}, and returns withPassed result', async () => {
		let pollCount = 0;
		const { calls, output } = await runNode(
			{
				operation: 'check',
				verifier: 'fact',
				items: {
					item: [{ statement: 'The Eiffel Tower is 330 metres tall.', context: 'Paris landmarks' }],
				},
				context: 'Shared disambiguation',
				excludeSources: 'acme.com, https://example.com/self\n10.1038/nature12373',
				suggestRewrite: true,
				language: 'en',
				visibility: 'private',
				waitForCompletion: true,
			},
			(opts) => {
				if (opts.method === 'POST' && opts.url === '/check') {
					return { check_id: 'chk_123', status: 'queued' };
				}
				if (opts.method === 'GET' && opts.url === '/checks/chk_123') {
					pollCount += 1;
					if (pollCount === 1) {
						return { check_id: 'chk_123', status: 'running' };
					}
					return {
						check_id: 'chk_123',
						verifier: 'fact',
						status: 'completed',
						result: 'clean',
						findings: [
							{
								index: 0,
								verifier: 'fact',
								statement: 'The Eiffel Tower is 330 metres tall.',
								status: 'completed',
								verdict: 'Accurate',
								confidence: 'high',
								triage: 'ok',
							},
						],
					};
				}
				throw new Error(`Unexpected request: ${opts.method} ${opts.url}`);
			},
			false,
			1,
			{ typeVersion: 2 },
		);

		expect(calls).toHaveLength(3);
		expect(calls[0].method).toBe('POST');
		expect(calls[0].url).toBe('/check');
		expect(calls[0].body).toEqual({
			verifier: 'fact',
			items: [{ statement: 'The Eiffel Tower is 330 metres tall.', context: 'Paris landmarks' }],
			context: 'Shared disambiguation',
			exclude_sources: ['acme.com', 'https://example.com/self', '10.1038/nature12373'],
			suggest_edits: true,
			language: 'en',
			visibility: 'private',
		});
		expect(calls[0].body).not.toHaveProperty('suggest_rewrite');
		expect(calls[0].body).not.toHaveProperty('depth');
		expect(output[0].json).toMatchObject({
			passed: true,
			check_id: 'chk_123',
			status: 'completed',
			result: 'clean',
		});
	});

	it('getCheck and cancelCheck call GET /checks/{id} and POST /checks/{id}/cancel', async () => {
		const getRun = await runNode(
			{ operation: 'getCheck', checkId: 'chk_456' },
			() => ({ check_id: 'chk_456', status: 'completed', result: 'issues_found', findings: [] }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(getRun.calls[0].method).toBe('GET');
		expect(getRun.calls[0].url).toBe('/checks/chk_456');
		expect(getRun.output[0].json.passed).toBe(false);

		const cancelRun = await runNode(
			{ operation: 'cancelCheck', checkId: 'chk_456' },
			() => ({ check_id: 'chk_456', status: 'cancelled', result: null, findings: [] }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(cancelRun.calls[0].method).toBe('POST');
		expect(cancelRun.calls[0].url).toBe('/checks/chk_456/cancel');
		expect(cancelRun.output[0].json.passed).toBeNull();
	});

	it('shows streamlined resources at @version 2 while keeping legacy resources at @version 1.4', () => {
		const props = new Lenz().description.properties;
		const v2Resources = props.find(
			(p) =>
				p.name === 'resource' &&
				JSON.stringify(p.displayOptions?.show?.['@version']).includes('"gte":2'),
		);
		const v14Resources = props.find(
			(p) =>
				p.name === 'resource' &&
				JSON.stringify(p.displayOptions?.show?.['@version']).includes('"lt":2'),
		);
		expect((v2Resources?.options as Array<{ value: string }>).map((o) => o.value)).toEqual([
			'account',
			'certificate',
			'check',
			'extract',
			'review',
		]);
		expect((v14Resources?.options as Array<{ value: string }>).map((o) => o.value)).toEqual([
			'account',
			'claim',
			'review',
			'verification',
		]);
	});

	it('check supports waitForCompletion: false, timeout, 429 check_in_flight retry, item caps, and math/logic/citation bodies', async () => {
		const noWait = await runNode(
			{
				operation: 'check',
				verifier: 'math',
				items: { item: [{ statement: '10% of 200 is 20.' }] },
				waitForCompletion: false,
			},
			() => ({ check_id: 'chk_mw', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(noWait.calls[0].body).toEqual({
			verifier: 'math',
			items: [{ statement: '10% of 200 is 20.' }],
			wait: false,
		});
		expect(noWait.output[0].json).toMatchObject({
			status: 'queued',
			check_id: 'chk_mw',
		});

		let attempts = 0;
		const inFlightAndTimeout = await runNode(
			{
				operation: 'check',
				verifier: 'citation',
				items: { item: [{ statement: 'According to [1].', url: 'https://example.com/1' }] },
				waitForCompletion: true,
				citationOptions: { maxWaitSeconds: 10 },
			},
			(opts) => {
				if (opts.method === 'POST' && opts.url === '/check') {
					attempts += 1;
					if (attempts === 1) {
						throw apiError(429, {
							code: 'check_in_flight',
							detail: '3 checks running',
							retry_after: 5,
						});
					}
					return { check_id: 'chk_to', status: 'queued' };
				}
				return { check_id: 'chk_to', status: 'running' };
			},
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(attempts).toBe(2);
		expect(inFlightAndTimeout.output[0].json).toMatchObject({
			status: 'timeout',
			passed: null,
			check_id: 'chk_to',
		});

		await expect(
			runNode(
				{
					operation: 'check',
					verifier: 'citation',
					items: {
						item: Array.from({ length: 21 }, (_, i) => ({
							statement: `Stmt ${i}`,
							url: 'https://example.com',
						})),
					},
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/at most 20 items/);

		await expect(
			runNode(
				{
					operation: 'check',
					verifier: 'fact',
					items: { item: [{ statement: 'Stmt 1' }] },
					excludeSources: Array.from({ length: 21 }, (_, i) => `ex${i}.com`).join(', '),
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/at most 20 entries/);
	});

	it('check supports reviewId and items[].review_index uniformly across verifiers (including optional statement)', async () => {
		const factLinked = await runNode(
			{
				operation: 'check',
				verifier: 'fact',
				reviewId: '  rev_abc123  ',
				items: { item: [{ statement: 'Claim A', review_index: '3' }, { review_index: '7' }] },
				waitForCompletion: false,
			},
			() => ({ check_id: 'chk_rev_fact', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(factLinked.calls[0].body).toEqual({
			verifier: 'fact',
			review_id: 'rev_abc123',
			items: [{ statement: 'Claim A', review_index: 3 }, { review_index: 7 }],
			wait: false,
		});

		const citLinked = await runNode(
			{
				operation: 'check',
				verifier: 'citation',
				reviewId: 'rev_abc123',
				items: { item: [{ review_index: '0' }, { review_index: '2' }] },
				waitForCompletion: false,
			},
			() => ({ check_id: 'chk_rev_cit', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(citLinked.calls[0].body).toEqual({
			verifier: 'citation',
			review_id: 'rev_abc123',
			items: [{ review_index: 0 }, { review_index: 2 }],
			wait: false,
		});
		expect(citLinked.calls[0].body).not.toHaveProperty('citation_indexes');

		await expect(
			runNode(
				{
					operation: 'check',
					verifier: 'fact',
					items: { item: [{ review_index: '0' }] },
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Review Index requires a Review ID/);

		await expect(
			runNode(
				{
					operation: 'check',
					verifier: 'fact',
					reviewId: 'rev_abc123',
					items: { item: [{ statement: 'Claim A', review_index: '-2' }] },
				},
				noCall,
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Review Index must be a non-negative whole number/);
	});

	it('getReview preserves unchecked overflow items alongside findings[]', async () => {
		const { output } = await runNode(
			{ operation: 'getReview', reviewId: 'rev_unchecked' },
			() => ({
				review_id: 'rev_unchecked',
				status: 'completed',
				outcome: 'clean',
				findings: [],
				unchecked: [
					{
						verifier: 'fact',
						index: 3,
						statement: 'Overflow statement.',
						citation: null,
						positions: [{ start: 100, end: 119 }],
					},
					{
						verifier: 'citation',
						index: 2,
						statement: 'Overflow citation claim.',
						citation: 'https://example.com/overflow',
						positions: [{ start: 120, end: 144 }],
					},
				],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(output[0].json.unchecked).toEqual([
			{
				verifier: 'fact',
				index: 3,
				statement: 'Overflow statement.',
				citation: null,
				positions: [{ start: 100, end: 119 }],
			},
			{
				verifier: 'citation',
				index: 2,
				statement: 'Overflow citation claim.',
				citation: 'https://example.com/overflow',
				positions: [{ start: 120, end: 144 }],
			},
		]);
	});

	it('extract shifts statements[].positions by leading whitespace and populates backward-compatible claims[]', async () => {
		const { output } = await runNode(
			{
				operation: 'extract',
				inputSource: 'text',
				text: '   Revenue grew 12%.',
				locate: true,
			},
			() => ({
				status: 'ok',
				statements: [
					{
						statement: 'Revenue grew 12%.',
						positions: [{ start: 0, end: 17, passage: 'Revenue grew 12%.' }],
					},
				],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(output[0].json.statement).toBe('Revenue grew 12%.');
		expect(output[0].json.claim).toBe('Revenue grew 12%.');
		expect(output[0].json.claims).toEqual([
			{
				claim: 'Revenue grew 12%.',
				positions: [{ start: 3, end: 20, passage: 'Revenue grew 12%.' }],
			},
		]);
		expect(output[0].json.locations).toEqual([
			{
				statement: 'Revenue grew 12%.',
				claim: 'Revenue grew 12%.',
				positions: [{ start: 3, end: 20, passage: 'Revenue grew 12%.' }],
			},
		]);
	});

	it('reviewDraft on @version 2 sends top-level max_checks (default 30) and suggest_edits instead of escalate', async () => {
		const defaultRun = await runNode(
			{
				operation: 'reviewDraft',
				draft: '  The Eiffel Tower is 330 metres tall.  ',
				waitForCompletion: false,
			},
			() => ({ review_id: 'rev_v2_default', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(defaultRun.calls[0].body).toEqual({
			text: 'The Eiffel Tower is 330 metres tall.',
			max_checks: 30,
		});
		expect(defaultRun.calls[0].body).not.toHaveProperty('escalate');

		const customRun = await runNode(
			{
				operation: 'reviewDraft',
				draft: 'A custom budget draft.',
				waitForCompletion: false,
				reviewOptions: { maxChecks: 50, suggestEdits: true },
			},
			() => ({ review_id: 'rev_v2_custom', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(customRun.calls[0].body).toEqual({
			text: 'A custom budget draft.',
			max_checks: 50,
			suggest_edits: true,
		});

		const zeroRun = await runNode(
			{
				operation: 'reviewDraft',
				draft: 'Zero budget draft.',
				waitForCompletion: false,
				reviewOptions: { maxChecks: 0 },
			},
			() => ({ review_id: 'rev_v2_zero', status: 'queued' }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(zeroRun.calls[0].body).toEqual({
			text: 'Zero budget draft.',
			max_checks: 0,
		});

		for (const bad of ['', 'five', -1, 101, 2.5]) {
			await expect(
				runNode(
					{
						operation: 'reviewDraft',
						draft: 'Invalid budget.',
						reviewOptions: { maxChecks: bad },
					},
					noCall,
					false,
					1,
					{ typeVersion: 2 },
				),
			).rejects.toThrow(/Max Checks must be a whole number from 0 to 100/);
		}
	});

	it('reviewDraft binary upload on @version 2 sends max_checks and suggest_edits form fields without escalate', async () => {
		const dummyDocx = Buffer.from('PK\x03\x04v2-review-binary');
		let capturedOptions: IHttpRequestOptions | undefined;

		await runNode(
			{
				operation: 'reviewDraft',
				inputSource: 'binary',
				binaryPropertyName: 'file',
				waitForCompletion: false,
				reviewOptions: { maxChecks: 40, suggestEdits: true },
			},
			(options) => {
				capturedOptions = options;
				return { review_id: 'rev_v2_multipart', status: 'queued' };
			},
			false,
			1,
			{ typeVersion: 2 },
			[
				{
					file: {
						buffer: dummyDocx,
						fileName: 'brief.docx',
						mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
					},
				},
			],
		);

		expect(capturedOptions).toBeDefined();
		expect(capturedOptions!.url).toBe('/review/file');
		const bodyString = (capturedOptions!.body as Buffer).toString('utf8');
		expect(bodyString).toContain('name="max_checks"\r\n\r\n40');
		expect(bodyString).toContain('name="suggest_edits"\r\n\r\ntrue');
		expect(bodyString).not.toContain('name="escalate"');
	});

	it('usage on @version 2 drops retired ask block and defaults verify/assess fallback cost to 1', async () => {
		const usageBody = {
			plan: 'pro',
			credits: { total: 1200, remaining: 900, extra: 60, resets_at: '2026-12-31T00:00:00Z' },
			costs: {},
			extract: { limit: 1000, remaining: 995, resets_at: '2026-12-07T00:00:00Z' },
		};
		const v2Usage = await runNode(
			{ operation: 'usage' },
			() => ({ ...usageBody }),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(v2Usage.output[0].json).not.toHaveProperty('ask');
		expect(v2Usage.output[0].json.verify).toMatchObject({
			quota_total: 1200,
			quota_remaining: 900,
			remaining: 900,
		});
		expect(v2Usage.output[0].json.assess).toMatchObject({
			quota_total: 1200,
			quota_remaining: 900,
			remaining: 900,
		});

		const v14Usage = await runNode(
			{ operation: 'usage' },
			() => ({ ...usageBody }),
			false,
			1,
			{ typeVersion: 1.4 },
		);
		expect(v14Usage.output[0].json).toHaveProperty('ask');
		expect((v14Usage.output[0].json.verify as IDataObject).remaining).toBe(900);
	});

	it('quota 402 error wording on @version 2 uses "check"/"checks" while preserving wire keys', async () => {
		const { output: errOut } = await runNode(
			{
				operation: 'check',
				verifier: 'fact',
				items: { item: [{ statement: 'Test statement' }] },
			},
			() => {
				throw apiError(402, {
					detail: '',
					code: 'no_credits',
					cost: 1,
					credits_remaining: 0,
					upgrade_url: 'https://lenz.io/plans',
					resets_at: '2026-12-31T00:00:00Z',
				});
			},
			true,
			1,
			{ typeVersion: 2 },
		);
		expect(errOut[0].json).toMatchObject({
			status_code: 402,
			code: 'no_credits',
			cost: 1,
			credits_remaining: 0,
			error_message: 'Lenz: No remaining Lenz checks.',
			error_description:
				'This call costs 1 check and you have 0 left. Retrying will not help — this clears when you top up or your monthly checks reset. See https://lenz.io/plans (checks reset 2026-12-31T00:00:00Z).',
		});

		const { output: pluralOut } = await runNode(
			{
				operation: 'reviewDraft',
				draft: 'Draft text',
			},
			() => {
				throw apiError(402, {
					detail: 'Insufficient checks.',
					code: 'no_credits',
					cost: 5,
					credits_remaining: 2,
				});
			},
			true,
			1,
			{ typeVersion: 2 },
		);
		expect(pluralOut[0].json.error_description).toContain('This call costs 5 checks and you have 2 left.');
	});

	it('fillReviewOutputKeys is safe when summary is omitted or null and preserves stats, warnings, progress, and unchecked', () => {
		const statsWithDomains = {
			checked: 4,
			issues: 1,
			failed: 1,
			unchecked: 2,
			sources: 12,
			domains: 7,
		};
		const warnings = [
			{
				code: 'budget_cap_reached',
				verifier: 'fact',
				message: 'Check budget reached; 2 statements remain unchecked.',
			},
			{
				code: 'input_truncated',
				verifier: null,
				message: 'Input exceeded the maximum length and was truncated.',
			},
		];
		const unchecked = [
			{
				verifier: 'fact',
				index: 4,
				statement: 'Deferred statement.',
				citation: null,
				positions: [{ start: 120, end: 139 }],
			},
		];

		const withoutSummary: IDataObject = {
			review_id: 'rev_no_summary',
			status: 'completed',
			outcome: 'issues_found',
			progress: null,
			stats: statsWithDomains,
			warnings,
			unchecked,
			findings: [
				{
					index: 0,
					verifier: 'fact',
					statement: 'Uncheckable greeting',
					status: 'failed',
					verdict: null,
					confidence: null,
					is_issue: false,
					rationale: null,
					failure: {
						code: 'no_checkable_claim',
						detail: 'Not a checkable statement.',
						failure_class: 'invalid_input',
						retryable: false,
					},
				},
			],
		};

		const filled = fillReviewOutputKeys(withoutSummary);
		expect(filled).not.toHaveProperty('summary');
		expect(filled.progress).toBeNull();
		expect(filled.stats).toEqual(statsWithDomains);
		expect(filled.warnings).toEqual(warnings);
		expect(filled.unchecked).toEqual(unchecked);
		expect(((filled.findings as IDataObject[])[0].failure as IDataObject).failure_reason).toBe('no_claim');

		const withNullSummary: IDataObject = {
			check_id: 'chk_null_summary',
			status: 'completed',
			outcome: 'clean',
			summary: null,
			progress: null,
			stats: {
				checked: 2,
				issues: 0,
				failed: 0,
				unchecked: 0,
				sources: 5,
				domains: null,
			},
			warnings: [],
			findings: [],
		};

		const filledNull = fillReviewOutputKeys(withNullSummary);
		expect(filledNull.summary).toBeNull();
		expect(filledNull.stats).toEqual({
			checked: 2,
			issues: 0,
			failed: 0,
			unchecked: 0,
			sources: 5,
			domains: null,
		});
		expect(filledNull.warnings).toEqual([]);
	});

	it('reviewDraft, getReview, and listReviews preserve progress, stats (including domains: null), and warnings untouched', async () => {
		const runningProgress = {
			stage: 'researching',
			queries: ['eu ai act entry into force'],
			domains: ['eur-lex.europa.eu'],
			statements_found: 5,
			citations_found: 2,
			poll_after_seconds: 7,
		};
		const terminalStats = {
			checked: 5,
			issues: 1,
			failed: 0,
			unchecked: 1,
			sources: 14,
			domains: 8,
		};
		const redactedStats = {
			checked: 3,
			issues: 0,
			failed: 0,
			unchecked: 0,
			sources: 6,
			domains: null,
		};
		const warnings = [
			{
				code: 'budget_cap_reached',
				verifier: 'fact',
				message: '1 statement remains unchecked.',
			},
		];

		const sleepMock = sleep as unknown as jest.Mock;
		sleepMock.mockClear();
		let pollCount = 0;
		const draftRun = await runNode(
			{ operation: 'reviewDraft', draft: 'Draft text with facts.', waitForCompletion: true },
			(opts) => {
				if (opts.method === 'POST' && opts.url === '/review') {
					return { review_id: 'rev_psw_1', status: 'queued' };
				}
				if (opts.method === 'GET' && opts.url === '/reviews/rev_psw_1') {
					pollCount += 1;
					if (pollCount === 1) {
						return {
							review_id: 'rev_psw_1',
							status: 'running',
							outcome: null,
							poll_after_seconds: null,
							progress: runningProgress,
							stats: null,
							warnings: [],
						};
					}
					return {
						review_id: 'rev_psw_1',
						status: 'completed',
						result: 'issues_found',
						progress: null,
						stats: terminalStats,
						warnings,
						findings: [
							{
								index: 0,
								verifier: 'fact',
								statement: 'Claim A.',
								status: 'completed',
								verdict: 'Inaccurate',
								confidence: 'high',
								triage: 'fix',
							},
						],
					};
				}
				throw new Error(`Unexpected request: ${opts.method} ${opts.url}`);
			},
			false,
			1,
			{ typeVersion: 2 },
		);

		expect(sleepMock.mock.calls[0][0]).toBe(7000);
		expect(draftRun.output[0].json).toMatchObject({
			passed: false,
			review_id: 'rev_psw_1',
			status: 'completed',
			result: 'issues_found',
			progress: null,
			stats: terminalStats,
			warnings,
		});

		const getRunning = await runNode(
			{ operation: 'getReview', reviewId: 'rev_psw_running' },
			() => ({
				review_id: 'rev_psw_running',
				status: 'running',
				result: null,
				progress: runningProgress,
				stats: redactedStats,
				warnings,
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(getRunning.output[0].json).toMatchObject({
			passed: null,
			review_id: 'rev_psw_running',
			progress: runningProgress,
			stats: redactedStats,
			warnings,
		});

		const listed = await runNode(
			{ operation: 'listReviews', limit: 2 },
			() => ({
				total: 2,
				items: [
					{
						review_id: 'rev_list_1',
						status: 'completed',
						result: 'clean',
						progress: null,
						stats: terminalStats,
						warnings: [],
					},
					{
						review_id: 'rev_list_2',
						status: 'completed',
						result: 'issues_found',
						progress: null,
						stats: redactedStats,
						warnings,
					},
				],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(listed.output.map((item) => item.json)).toEqual([
			{
				passed: true,
				review_id: 'rev_list_1',
				status: 'completed',
				result: 'clean',
				progress: null,
				stats: terminalStats,
				warnings: [],
				claim_limit_reached: false,
				citation_limit_reached: false,
			},
			{
				passed: false,
				review_id: 'rev_list_2',
				status: 'completed',
				result: 'issues_found',
				progress: null,
				stats: redactedStats,
				warnings,
				claim_limit_reached: false,
				citation_limit_reached: false,
			},
		]);
	});

	it('check, getCheck, and cancelCheck preserve progress, stats (including domains: null), and warnings untouched', async () => {
		const checkProgress = {
			stage: 'verifying',
			queries: ['eiffel tower height'],
			domains: ['toureiffel.paris'],
			statements_found: 1,
			citations_found: 0,
		};
		const checkStats = {
			checked: 1,
			issues: 0,
			failed: 0,
			unchecked: 0,
			sources: 4,
			domains: null,
		};
		const checkWarnings = [
			{
				code: 'source_excluded',
				verifier: 'fact',
				message: 'Excluded source domain was skipped.',
			},
		];

		let polls = 0;
		const polledCheck = await runNode(
			{
				operation: 'check',
				verifier: 'fact',
				items: { item: [{ statement: 'The Eiffel Tower is 330 metres tall.' }] },
				waitForCompletion: true,
			},
			(opts) => {
				if (opts.method === 'POST' && opts.url === '/check') {
					return { check_id: 'chk_psw_1', status: 'queued' };
				}
				if (opts.method === 'GET' && opts.url === '/checks/chk_psw_1') {
					polls += 1;
					if (polls === 1) {
						return {
							check_id: 'chk_psw_1',
							status: 'running',
							progress: checkProgress,
							stats: null,
							warnings: [],
						};
					}
					return {
						check_id: 'chk_psw_1',
						verifier: 'fact',
						status: 'completed',
						result: 'clean',
						progress: null,
						stats: checkStats,
						warnings: checkWarnings,
						findings: [
							{
								index: 0,
								verifier: 'fact',
								statement: 'The Eiffel Tower is 330 metres tall.',
								status: 'completed',
								verdict: 'Accurate',
								confidence: 'high',
								triage: 'ok',
							},
						],
					};
				}
				throw new Error(`Unexpected request: ${opts.method} ${opts.url}`);
			},
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(polledCheck.output[0].json).toMatchObject({
			passed: true,
			check_id: 'chk_psw_1',
			progress: null,
			stats: checkStats,
			warnings: checkWarnings,
		});

		const syncCheck = await runNode(
			{
				operation: 'check',
				verifier: 'math',
				items: { item: [{ statement: '2 + 2 = 4' }] },
				waitForCompletion: false,
			},
			() => ({
				check_id: 'chk_psw_sync',
				verifier: 'math',
				status: 'completed',
				outcome: 'clean',
				progress: null,
				stats: { checked: 1, issues: 0, failed: 0, unchecked: 0, sources: 0, domains: 0 },
				warnings: [],
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(syncCheck.output[0].json).toMatchObject({
			passed: true,
			check_id: 'chk_psw_sync',
			progress: null,
			stats: { checked: 1, issues: 0, failed: 0, unchecked: 0, sources: 0, domains: 0 },
			warnings: [],
		});

		const fetchedCheck = await runNode(
			{ operation: 'getCheck', checkId: 'chk_psw_2' },
			() => ({
				check_id: 'chk_psw_2',
				verifier: 'fact',
				status: 'running',
				outcome: null,
				progress: checkProgress,
				stats: checkStats,
				warnings: checkWarnings,
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(fetchedCheck.output[0].json).toMatchObject({
			passed: null,
			check_id: 'chk_psw_2',
			progress: checkProgress,
			stats: checkStats,
			warnings: checkWarnings,
		});

		const cancelledCheck = await runNode(
			{ operation: 'cancelCheck', checkId: 'chk_psw_2' },
			() => ({
				check_id: 'chk_psw_2',
				verifier: 'fact',
				status: 'cancelled',
				outcome: null,
				progress: null,
				stats: checkStats,
				warnings: checkWarnings,
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(cancelledCheck.output[0].json).toMatchObject({
			passed: null,
			check_id: 'chk_psw_2',
			status: 'cancelled',
			progress: null,
			stats: checkStats,
			warnings: checkWarnings,
		});
	});

	it('preserves result, findings[].triage, stats.triage, and stats.completed and derives passed from result / triage', async () => {
		const triageStats = {
			completed: 3,
			triage: { fix: 1, review: 1, ok: 1, not_checked: 0 },
			sources: 12,
			domains: 5,
		};
		const triageFindings = [
			{
				index: 0,
				verifier: 'fact',
				statement: 'Claim A.',
				status: 'completed',
				verdict: 'Inaccurate',
				confidence: 'high',
				triage: 'fix',
				is_issue: true,
			},
			{
				index: 1,
				verifier: 'fact',
				statement: 'Claim B.',
				status: 'completed',
				verdict: 'No Public Record',
				confidence: 'low',
				triage: 'review',
				is_issue: true,
			},
			{
				index: 2,
				verifier: 'fact',
				statement: 'Claim C.',
				status: 'completed',
				verdict: 'Accurate',
				confidence: 'high',
				triage: 'ok',
				is_issue: false,
			},
		];

		// 1. result drives passed for every terminal result value
		for (const [result, expectedPassed] of [
			['clean', true],
			['needs_review', false],
			['issues_found', false],
			['incomplete', false],
			['unchecked', false],
		] as const) {
			const res = await runNode(
				{ operation: 'getReview', reviewId: `rev_${result}` },
				() => ({
					review_id: `rev_${result}`,
					status: 'completed',
					result,
					outcome: result === 'needs_review' ? 'issues_found' : result,
					stats: triageStats,
					findings: triageFindings,
				}),
				false,
				1,
				{ typeVersion: 2 },
			);
			expect(res.output[0].json).toMatchObject({
				passed: expectedPassed,
				result,
				stats: triageStats,
				findings: triageFindings,
			});
		}

		// 2. When result and outcome are absent, passed derives from findings[].triage === 'ok'
		const okOnly = await runNode(
			{ operation: 'getCheck', checkId: 'chk_triage_ok' },
			() => ({
				check_id: 'chk_triage_ok',
				verifier: 'fact',
				status: 'completed',
				result: null,
				outcome: null,
				stats: { completed: 1, triage: { fix: 0, review: 0, ok: 1, not_checked: 0 }, sources: 2, domains: 2 },
				findings: [{ index: 0, verifier: 'fact', status: 'completed', triage: 'ok' }],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(okOnly.output[0].json.passed).toBe(true);

		const reviewOnly = await runNode(
			{ operation: 'getCheck', checkId: 'chk_triage_review' },
			() => ({
				check_id: 'chk_triage_review',
				verifier: 'citation',
				status: 'completed',
				result: null,
				outcome: null,
				stats: { completed: 1, triage: { fix: 0, review: 1, ok: 0, not_checked: 0 }, sources: 1, domains: 1 },
				findings: [{ index: 0, verifier: 'citation', status: 'completed', triage: 'review', is_issue: false }],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(reviewOnly.output[0].json.passed).toBe(false);

		// 3. listReviews preserves result and stats.triage / stats.completed
		const listed = await runNode(
			{ operation: 'listReviews', returnAll: false, limit: 10 },
			() => ({
				items: [
					{
						review_id: 'rev_list_1',
						status: 'completed',
						result: 'needs_review',
						outcome: 'issues_found',
						stats: triageStats,
					},
				],
				has_more: false,
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(listed.output[0].json).toMatchObject({
			passed: false,
			review_id: 'rev_list_1',
			result: 'needs_review',
			outcome: 'issues_found',
			stats: triageStats,
		});
	});

	it('getReview sends repeated triage query params and rejects invalid or conflicting filter combinations', async () => {
		const multi = await runNode(
			{ operation: 'getReview', reviewId: 'rev_triage_1', triage: ['fix', 'review', 'fix'] },
			() => ({
				review_id: 'rev_triage_1',
				status: 'completed',
				result: 'issues_found',
				outcome: 'issues_found',
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(multi.calls[0].url).toBe('/reviews/rev_triage_1');
		expect(multi.calls[0].qs).toEqual({ triage: ['fix', 'review'] });
		expect(multi.calls[0].arrayFormat).toBe('repeat');

		const singleExpr = await runNode(
			{ operation: 'getReview', reviewId: 'rev_triage_2', triage: 'ok' },
			() => ({
				review_id: 'rev_triage_2',
				status: 'completed',
				result: 'clean',
				outcome: 'clean',
				findings: [],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(singleExpr.calls[0].qs).toEqual({ triage: ['ok'] });
		expect(singleExpr.calls[0].arrayFormat).toBe('repeat');

		await expect(
			runNode(
				{ operation: 'getReview', reviewId: 'rev_triage_3', issuesOnly: true, triage: ['fix'] },
				() => ({}),
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Cannot combine Issues Only with Triage Filter/);

		await expect(
			runNode(
				{ operation: 'getReview', reviewId: 'rev_triage_4', triage: ['fix', 'bogus'] },
				() => ({}),
				false,
				1,
				{ typeVersion: 2 },
			),
		).rejects.toThrow(/Invalid Triage Filter value\(s\): bogus/);
	});

	it('preserves findings[].review_index (priority-ordered, null, or omitted) and unchecked[].verifier including visual', async () => {
		const priorityFindings: Finding[] = [
			{
				index: 0,
				review_index: 4,
				verifier: 'fact',
				statement: 'Claim at review_index 4.',
				status: 'completed',
				verdict: 'Inaccurate',
				confidence: 'high',
				triage: 'fix',
				is_issue: true,
			},
			{
				index: 1,
				review_index: 0,
				verifier: 'visual',
				statement: 'Chart axis mismatch.',
				status: 'completed',
				verdict: 'Inaccurate',
				confidence: 'high',
				triage: 'fix',
				is_issue: true,
			},
			{
				index: 2,
				review_index: 1,
				verifier: 'fact',
				statement: 'Claim at review_index 1.',
				status: 'completed',
				verdict: 'Accurate',
				confidence: 'high',
				triage: 'ok',
				is_issue: false,
			},
		];
		const visualOnlyUnchecked: UncheckedItem[] = [
			{
				verifier: 'visual',
				index: 2,
				statement: 'Figure 3 revenue chart.',
				citation: null,
				positions: null,
			},
		];

		// 1. getReview preserves priority-ordered findings with review_index and visual unchecked items
		//    without falsely setting claim_limit_reached or citation_limit_reached.
		const reviewOut = await runNode(
			{ operation: 'getReview', reviewId: 'rev_ridx_1' },
			() => ({
				review_id: 'rev_ridx_1',
				status: 'completed',
				result: 'issues_found',
				findings: priorityFindings,
				unchecked: visualOnlyUnchecked,
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect(reviewOut.output[0].json).toMatchObject({
			passed: false,
			review_id: 'rev_ridx_1',
			findings: priorityFindings,
			unchecked: visualOnlyUnchecked,
			claim_limit_reached: false,
			citation_limit_reached: false,
		});

		// 2. getCheck preserves findings[].review_index when present (linked check) and stays
		//    backwards-compatible when review_index is absent (standalone or older payload).
		const linkedFinding: Finding = {
			index: 0,
			review_index: 4,
			verifier: 'fact',
			statement: 'Claim at review_index 4.',
			status: 'completed',
			verdict: 'Accurate',
			confidence: 'high',
			triage: 'ok',
			is_issue: false,
		};
		const legacyFinding: Finding = {
			index: 0,
			verifier: 'fact',
			statement: 'Standalone claim.',
			status: 'completed',
			verdict: 'Accurate',
			confidence: 'high',
			triage: 'ok',
			is_issue: false,
		};

		const linkedCheck = await runNode(
			{ operation: 'getCheck', checkId: 'chk_ridx_linked' },
			() => ({
				check_id: 'chk_ridx_linked',
				verifier: 'fact',
				status: 'completed',
				result: 'clean',
				findings: [linkedFinding],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		expect((linkedCheck.output[0].json.findings as Finding[])[0].review_index).toBe(4);
		expect(linkedCheck.output[0].json.passed).toBe(true);

		const standaloneCheck = await runNode(
			{ operation: 'getCheck', checkId: 'chk_ridx_standalone' },
			() => ({
				check_id: 'chk_ridx_standalone',
				verifier: 'fact',
				status: 'completed',
				result: 'clean',
				findings: [legacyFinding],
			}),
			false,
			1,
			{ typeVersion: 2 },
		);
		const returnedStandalone = (standaloneCheck.output[0].json.findings as Finding[])[0];
		expect(returnedStandalone).not.toHaveProperty('review_index');
		expect(standaloneCheck.output[0].json.passed).toBe(true);
	});
});
