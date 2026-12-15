import type { INodeProperties, INodePropertyCollection } from 'n8n-workflow';

import { Lenz } from '../Lenz.node';

/**
 * The input fields were relabelled "Claim" (a document is text, a claim is a
 * claim). The parameter NAMES are what saved workflows persist, so they must
 * not move: a workflow built on 0.4.0 has to load and run unchanged. Body
 * tests alone cannot catch a key rename — the request would still be right
 * while every saved workflow silently lost its input.
 */
describe('parameter keys survive the Claim relabel', () => {
	const props = new Lenz().description.properties;
	const forOperation = (op: string): INodeProperties[] =>
		props.filter((p) => ((p.displayOptions?.show?.operation as string[] | undefined) ?? []).includes(op));

	it('Assess shows "Claim" on the saved key `text`', () => {
		const field = forOperation('assess').find((p) => p.displayName === 'Claim');
		expect(field?.name).toBe('text');
		expect(forOperation('assess').some((p) => p.displayName === 'Text')).toBe(false);
	});

	it('Extract keeps "Text" on `text`', () => {
		const field = forOperation('extract').find((p) => p.displayName === 'Text');
		expect(field?.name).toBe('text');
		expect(forOperation('extract').map((p) => p.name)).toEqual(
			expect.arrayContaining(['inputSource', 'text', 'binaryPropertyName']),
		);
	});

	it('Verify keeps "Claim" on `claim`', () => {
		const field = forOperation('verify').find((p) => p.displayName === 'Claim');
		expect(field?.name).toBe('claim');
	});

	it('each batch item shows "Claim" on the saved key `text`', () => {
		const batch = props.find((p) => p.name === 'batchClaims');
		const collection = (batch?.options as INodePropertyCollection[])[0];
		const field = collection.values.find((v) => v.displayName === 'Claim');
		expect(field?.name).toBe('text');
	});

	it('Select keeps `selectedClaims`', () => {
		expect(forOperation('select').some((p) => p.name === 'selectedClaims')).toBe(true);
	});
});

describe('Review resource parameter keys (saved in 0.8.0 workflows)', () => {
	const props = new Lenz().description.properties;
	const forOperation = (op: string): INodeProperties[] =>
		props.filter((p) => ((p.displayOptions?.show?.operation as string[] | undefined) ?? []).includes(op));
	const names = (op: string) => forOperation(op).map((p) => p.name);

	it.each([
		['reviewDraft', ['draft', 'waitForCompletion', 'reviewOptions', 'visibility', 'language', 'inputSource', 'binaryPropertyName', 'startPage', 'endPage']],
		['getReview', ['reviewId', 'issuesOnly', 'triage']],
		['listReviews', ['returnAll', 'limit']],
		['exportReview', ['reviewId', 'binaryPropertyName']],
		['checkCitations', ['citationInput', 'citationText', 'citationPairs', 'maxCitations', 'citationOptions']],
		['getCitationCheck', ['citecheckId']],
	])('%s keeps its keys', (op, keys) => {
		expect(names(op)).toEqual(expect.arrayContaining(keys));
	});

	const collectionKeys = (name: string) =>
		(props.find((p) => p.name === name)?.options as INodeProperties[]).map((o) => o.name).sort();

	it('Options keep their keys, with Max Wait at 600 inside them', () => {
		expect(collectionKeys('reviewOptions')).toEqual(
			[
				'confidence',
				'depth',
				'maxAssessments',
				'maxCitations',
				'maxVerifications',
				'maxWaitSeconds',
				'suggestEdits',
				'verdicts',
				'webhookUrl',
			].sort(),
		);
		expect(collectionKeys('citationOptions')).toEqual(['maxWaitSeconds', 'webhookUrl']);
		for (const name of ['reviewOptions', 'citationOptions']) {
			const wait = (props.find((p) => p.name === name)?.options as INodeProperties[]).find(
				(o) => o.name === 'maxWaitSeconds',
			);
			expect(wait?.default).toBe(600);
		}
	});

	// Whether a copy is shown at a node version, read the way n8n reads
	// `@version`: a literal list, or `_cnd` ranges (only lt / gte are used here).
	const shownAtVersion = (copy: INodeProperties, version: number) => {
		const conditions = copy.displayOptions?.show?.['@version'] as unknown[] | undefined;
		if (conditions === undefined) return true;
		return conditions.some((c) => {
			if (typeof c === 'number') return c === version;
			const cnd = (c as { _cnd: { lt?: number; gte?: number } })._cnd;
			if (cnd.lt === undefined && cnd.gte === undefined) {
				throw new Error(`unhandled @version condition ${JSON.stringify(c)}`);
			}
			return (cnd.lt === undefined || version < cnd.lt) && (cnd.gte === undefined || version >= cnd.gte);
		});
	};

	it('at every node version, a shared key keeps one type and never shows twice for an operation', () => {
		const versions = new Lenz().description.version as number[];
		for (const version of versions) {
			for (const key of ['waitForCompletion', 'maxWaitSeconds', 'webhookUrl', 'operation', 'additionalFields', 'language']) {
				const copies = props.filter((p) => p.name === key && shownAtVersion(p, version));
				if (key !== 'operation') {
					expect([key, version, new Set(copies.map((c) => c.type)).size]).toEqual([key, version, 1]);
				}
				const seen = new Map<string, number>();
				for (const copy of copies) {
					for (const op of (copy.displayOptions?.show?.operation as string[] | undefined) ?? []) {
						seen.set(op, (seen.get(op) ?? 0) + 1);
					}
				}
				for (const [op, n] of seen) expect([key, version, op, n]).toEqual([key, version, op, 1]);
			}
		}
	});

	it('supplied_sources is available under additionalFields on verify, reviewDraft, checkCitations, and check', () => {
		const additional = props.find((p) => p.name === 'additionalFields');
		expect(additional?.type).toBe('collection');
		const ops = (additional?.displayOptions?.show?.operation as string[] | undefined) ?? [];
		expect(ops.sort()).toEqual(['check', 'checkCitations', 'reviewDraft', 'verify']);

		const options = additional?.options as INodeProperties[];
		const supplied = options.find((o) => o.name === 'supplied_sources');
		expect(supplied?.type).toBe('fixedCollection');
		const sourceCollection = (supplied?.options as INodePropertyCollection[])[0];
		const fieldNames = sourceCollection.values.map((v) => v.name).sort();
		expect(fieldNames).toEqual(['cite', 'doi', 'published_date', 'text', 'title', 'url']);
	});

	it('citationPairs includes source_text and published_date values', () => {
		const pairsProp = props.find((p) => p.name === 'citationPairs');
		const values = ((pairsProp?.options as INodePropertyCollection[])[0]?.values ?? []).map((v) => v.name);
		expect(values).toEqual(
			expect.arrayContaining(['cite', 'doi', 'published_date', 'source_text', 'statement', 'url']),
		);
	});

	it('check operation omits depth and citationIndexes, exposes reviewId/review_index, and reviewOptions maxAssessments ceiling is 100', () => {
		const checkProps = forOperation('check');
		expect(checkProps.some((p) => p.name === 'depth')).toBe(false);
		expect(checkProps.some((p) => p.name === 'citationIndexes')).toBe(false);
		expect(checkProps.map((p) => p.name)).toContain('reviewId');
		const itemsProp = checkProps.find((p) => p.name === 'items');
		const itemFieldNames = ((itemsProp?.options as INodePropertyCollection[])[0]?.values ?? []).map(
			(v) => v.name,
		);
		expect(itemFieldNames).toContain('review_index');
		const reviewOpts = props.find((p) => p.name === 'reviewOptions')?.options as INodeProperties[];
		const maxAssessments = reviewOpts.find((o) => o.name === 'maxAssessments');
		expect(maxAssessments?.default).toBe(30);
		expect(maxAssessments?.typeOptions).toEqual({ minValue: 0, maxValue: 100 });
	});

	it('v2 reviewOptions exposes context and excludeSources while v1 reviewOptions remains unchanged', () => {
		const v1 = props.find((p) => p.name === 'reviewOptions' && shownAtVersion(p, 1.4));
		const v2 = props.find((p) => p.name === 'reviewOptions' && shownAtVersion(p, 2));
		const v1Opts = (v1?.options as INodeProperties[]) ?? [];
		const v2Opts = (v2?.options as INodeProperties[]) ?? [];

		expect(v1Opts.some((o) => o.name === 'context')).toBe(false);
		expect(v1Opts.some((o) => o.name === 'excludeSources')).toBe(false);
		expect(v2Opts.map((o) => o.name)).toEqual([
			'context',
			'excludeSources',
			'maxChecks',
			'maxWaitSeconds',
			'suggestEdits',
			'verifiers',
			'webhookUrl',
		]);
		const verifiersOpt = v2Opts.find((o) => o.name === 'verifiers');
		expect(verifiersOpt).toMatchObject({
			displayName: 'Verifiers',
			name: 'verifiers',
			type: 'multiOptions',
			default: [],
		});
		expect(
			((verifiersOpt?.options as Array<{ value: string }>) ?? []).map((o) => o.value).sort(),
		).toEqual(['citation', 'fact', 'logic', 'math', 'visual']);
		const contextOpt = v2Opts.find((o) => o.name === 'context');
		expect(contextOpt).toMatchObject({
			displayName: 'Context',
			name: 'context',
			type: 'string',
			typeOptions: { rows: 3 },
			default: '',
			displayOptions: {
				hide: {
					'/inputSource': ['binary'],
				},
			},
		});
		const excludeOpt = v2Opts.find((o) => o.name === 'excludeSources');
		expect(excludeOpt).toMatchObject({
			displayName: 'Exclude Sources',
			name: 'excludeSources',
			type: 'string',
			default: '',
			placeholder: 'example.com, https://example.com/article',
		});
		// Available for both Text and Binary File reviews (never hidden on binary).
		expect(excludeOpt?.displayOptions).toBeUndefined();
	});

	it('v2 extract exposes top-level context hidden on binary while v1 extract remains unchanged', () => {
		const extractAt = (version: number) =>
			props.filter(
				(p) =>
					(p.displayOptions?.show?.operation as string[] | undefined)?.includes('extract') &&
					shownAtVersion(p, version),
			);

		expect(extractAt(1.4).some((p) => p.name === 'context')).toBe(false);
		const v2Extract = extractAt(2);
		const contextProp = v2Extract.find((p) => p.name === 'context');
		expect(contextProp).toMatchObject({
			displayName: 'Context',
			name: 'context',
			type: 'string',
			typeOptions: { rows: 3 },
			default: '',
			displayOptions: {
				show: {
					operation: ['extract'],
					'@version': [{ _cnd: { gte: 2 } }],
				},
				hide: {
					inputSource: ['binary'],
				},
			},
		});
	});

	it('canonical listReviews, listChecks, deleteCheck, listCertificates, and getCertificate expose expected keys', () => {
		expect(names('listReviews')).toEqual(expect.arrayContaining(['returnAll', 'limit', 'reviewFilters']));
		expect(names('listChecks')).toEqual(expect.arrayContaining(['returnAll', 'limit', 'checkFilters']));
		expect(names('deleteCheck')).toEqual(expect.arrayContaining(['checkId']));
		expect(names('listCertificates')).toEqual(
			expect.arrayContaining(['returnAll', 'limit', 'certificateFilters']),
		);
		expect(names('getCertificate')).toEqual(expect.arrayContaining(['certificateId']));
		expect(names('check')).toEqual(expect.arrayContaining(['suggestRewrite']));
		expect(names('assess')).toEqual(expect.arrayContaining(['suggestRewrite']));
		expect(collectionKeys('reviewFilters')).toEqual(['createdAfter', 'status']);
		expect(collectionKeys('checkFilters')).toEqual(['createdAfter', 'reviewId', 'status', 'verifier']);
		expect(collectionKeys('certificateFilters')).toEqual([
			'checkId',
			'createdAfter',
			'reviewId',
			'status',
		]);
	});
});
