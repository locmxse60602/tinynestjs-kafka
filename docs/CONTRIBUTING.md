# Contributing

This package is a TypeScript/NestJS library. Keep source changes aligned with
the public API in `src/index.ts`, then update docs and tests in the same change.

## Development Setup

1. Install Node.js 18 or newer.
2. Install dependencies with the package manager recorded in `package.json`.
3. Run the build and tests before opening a PR.

```bash
npm install
npm run build
npm test
```

## Available Scripts

<!-- AUTO-GENERATED:SCRIPTS START -->
Generated from `package.json` scripts.

| Command | Description |
|---|---|
| `npm run prebuild` | Remove the generated `dist` directory before building. |
| `npm run build` | Compile the library with the Nest CLI. |
| `npm run publish` | Publish the package to npm with public access. |
| `npm run format` | Format TypeScript source and test files with Prettier. |
| `npm run lint` | Run ESLint over source and test files with auto-fix enabled. |
| `npm test` | Run the Jest test suite. |
| `npm run test:watch` | Run Jest in watch mode. |
| `npm run test:cov` | Run Jest with coverage reporting. |
| `npm run test:e2e` | Run Jest with `./test/jest-e2e.json`. This config file is not currently present in the repo. |
<!-- AUTO-GENERATED:SCRIPTS END -->

## Source-Of-Truth Files

<!-- AUTO-GENERATED:SOURCE_OF_TRUTH START -->
Generated from the current repository layout.

| Source | What It Controls |
|---|---|
| `package.json` | Package metadata, scripts, runtime dependencies, dev dependencies, Jest configuration. |
| `src/index.ts` | Public package exports. |
| `src/kafka.module.ts` | Dynamic module setup and exported Nest providers. |
| `src/interfaces/kafka-options.interface.ts` | Module configuration contract. |
| `src/interfaces/metadata.ts` | Decorator, retry, DLQ, and per-handler option contracts. |
| `src/kafka-consumer.service.ts` | Consumer discovery, registry, handler dispatch, retry, and DLQ behavior. |
| `src/kafka.service.ts` | Producer lifecycle, send behavior, and KafkaJS client setup. |
| `src/kafka-reply.service.ts` | Request-reply correlation behavior. |
| `src/kafka-transaction.service.ts` | Transactional producer behavior. |
| `readme.md` | User-facing installation and usage examples. |
| `docs/API.md` | Developer-facing public API and service selection reference. |
<!-- AUTO-GENERATED:SOURCE_OF_TRUTH END -->

## Testing Procedure

Run fast verification during development:

```bash
npm test -- --runInBand
```

Run coverage before publishing or opening a larger PR:

```bash
npm run test:cov -- --runInBand
```

Coverage should stay at or above 80%. Add focused tests for:

- new public exports
- module wiring and DI behavior
- decorator metadata and provider discovery
- producer, consumer, reply, and transaction failure paths
- retry and DLQ behavior

## Code Style

Use the repo scripts rather than editor-only formatting:

```bash
npm run format
npm run lint
```

The lint script currently runs with `--fix`, so review the resulting diff before
committing.

## Documentation Procedure

When changing public behavior:

1. Update the source-of-truth TypeScript first.
2. Update `docs/API.md` if exports, services, decorators, or options change.
3. Update `readme.md` if the user-facing usage changes.
4. Update `structure.md` if files are added, removed, or renamed.
5. Keep generated sections between `<!-- AUTO-GENERATED:... START -->` and
   `<!-- AUTO-GENERATED:... END -->` markers.

## PR Checklist

- `npm run build` passes.
- `npm test -- --runInBand` passes.
- `npm run test:cov -- --runInBand` passes with 80%+ coverage.
- `npm run lint` passes.
- Public API changes are reflected in `docs/API.md` and `readme.md`.
- No secrets, broker credentials, or environment-specific values are committed.
- Backward compatibility is preserved or called out clearly.
