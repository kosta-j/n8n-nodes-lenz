/* eslint-disable @n8n/community-nodes/no-restricted-imports, @n8n/community-nodes/no-restricted-globals */
// Source-scanning ratchet for Lenz.node.ts. It reads the node's source with
// fs, which n8n's community-package scanner forbids anywhere under nodes/ or
// credentials/ (tests included), so it lives here, outside the scanned tree.
import * as fs from 'fs';
import * as path from 'path';

import { Lenz } from '../nodes/Lenz/Lenz.node';

describe('Phase 4: repo-local endpoint ratchet (targeting n8n 1.0)', () => {
	const NODE_FILE = path.join(__dirname, '..', 'nodes', 'Lenz', 'Lenz.node.ts');
	const src = fs.readFileSync(NODE_FILE, 'utf8');

	// Explicit, enumerated allowlist of legacy operations targeting n8n 1.0 removal.
	// Do NOT add new operations here.
	const LEGACY_OPERATIONS = new Set([
		'assess',
		'verify',
		'verifyStatus',
		'cancelVerification',
		'verifyBatch',
		'select',
		'getVerification',
		'deleteVerification',
		'listVerifications',
		'listRelated',
		'checkCitations',
		'getCitationCheck',
		'cancelCitationCheck',
	]);

	const CANONICAL_OPERATIONS = new Set([
		'reviewDraft',
		'getReview',
		'listReviews',
		'cancelReview',
		'exportReview',
		'check',
		'getCheck',
		'listChecks',
		'cancelCheck',
		'deleteCheck',
		'listCertificates',
		'getCertificate',
		'extract',
		'usage',
		'webhookSecret',
	]);

	it('never calls any deprecated API endpoint anywhere in Lenz.node.ts', () => {
		expect(src).not.toMatch(/['"`]\/assess\b/);
		expect(src).not.toMatch(/['"`]\/verify\b/);
		expect(src).not.toMatch(/['"`]\/verifications\b/);
		expect(src).not.toMatch(/['"`]\/citecheck\b/);
		expect(src).not.toMatch(/['"`]\/citechecks\b/);
		expect(src).not.toMatch(/withLegacyCitecheckPassed/);
	});

	it('never builds or sends deprecated request fields escalate, max_citations, suggest_rewrite, or view=issues', () => {
		expect(src).not.toMatch(/body\.escalate\s*=/);
		expect(src).not.toMatch(/fields\.escalate\s*=/);
		expect(src).not.toMatch(/body\.max_citations\s*=/);
		expect(src).not.toMatch(/fields\.max_citations\s*=/);
		expect(src).not.toMatch(/\bsuggest_rewrite\b/);
		expect(src).not.toMatch(/view\s*:\s*['"`]issues['"`]/);
		expect(src).not.toMatch(/function reviewPolicy\b/);
	});

	it('never reads deprecated Bucket C response fields outcome, is_issue, or summary anywhere in Lenz.node.ts', () => {
		expect(src).not.toMatch(/\.outcome\b/);
		expect(src).not.toMatch(/\.is_issue\b/);
		expect(src).not.toMatch(/\.summary\b/);

		const fillReviewBlock = src.slice(
			src.indexOf('export function fillReviewOutputKeys('),
			src.indexOf('function shiftPositions('),
		);
		expect(fillReviewBlock).not.toMatch(/body\.summary\b/);
		expect(fillReviewBlock).not.toMatch(/body\.claims\b/);
		expect(fillReviewBlock).not.toMatch(/more_claims\b/);
	});

	it('canonical fillExtractOutputKeys never reads deprecated ExtractOut.claims', () => {
		const fillExtractBlock = src.slice(
			src.indexOf('export function fillExtractOutputKeys('),
			src.indexOf('const USAGE_BLOCKS'),
		);
		expect(fillExtractBlock).not.toMatch(/Array\.isArray\(body\.claims\)/);
		expect(fillExtractBlock).not.toMatch(/s\.claim\b/);
	});

	it('every operation in Lenz.node.ts is either canonical or in the explicit legacy allowlist, and legacy operations carry deprecation notes', () => {
		const desc = new Lenz().description;
		const opProps = desc.properties.filter((p) => p.name === 'operation');
		const seenLegacy = new Set<string>();
		for (const prop of opProps) {
			const options = (prop.options ?? []) as Array<{ value: string; description?: string }>;
			for (const opt of options) {
				const isCanonical = CANONICAL_OPERATIONS.has(opt.value);
				const isLegacy = LEGACY_OPERATIONS.has(opt.value);
				expect({ op: opt.value, known: isCanonical || isLegacy }).toEqual({
					op: opt.value,
					known: true,
				});
				if (isLegacy) {
					seenLegacy.add(opt.value);
					expect(opt.description ?? '').toMatch(/^Deprecated:/);
				}
			}
		}
		expect(seenLegacy.size).toBe(LEGACY_OPERATIONS.size);
	});
});
