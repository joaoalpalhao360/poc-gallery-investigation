require('dotenv').config();

const sql = require('mssql');
const { Client } = require('@opensearch-project/opensearch');

// Configuration via environment variables with sensible defaults for local docker-compose
const config = {
  // MSSQL
  sqlServer: process.env.SQL_SERVER,
  sqlDatabase: process.env.SQL_DATABASE,
  sqlUser: process.env.SQL_USER,
  sqlPassword: process.env.SQL_PASSWORD,
  sqlEncrypt: process.env.SQL_ENCRYPT ? process.env.SQL_ENCRYPT === 'true' : true,
  sqlTrustServerCertificate: process.env.SQL_TRUST_CERT ? process.env.SQL_TRUST_CERT === 'true' : false,

  // OpenSearch
  osNode: process.env.OPENSEARCH_NODE || 'https://localhost:9200',
  osUsername: process.env.OPENSEARCH_USERNAME || 'admin',
  osPassword: process.env.OPENSEARCH_PASSWORD || process.env.OPENSEARCH_INITIAL_ADMIN_PASSWORD || '@360Imprimir',

  // ETL
  batchSize: Number(process.env.BATCH_SIZE || 1000),
};

const PARTIAL_QUERY_STATUS_1 = `
SELECT
    [PT].[ProductTemplateId], [SubProductId], [NumberViews], [ColorCode], [HasLogo], [Orientation], [TemplateStatus360]
FROM [S360_aa].[ProductTemplate] [PT]
WHERE [PT].[TemplateStatus360] = 1
`;

// Aggregate all owners per template into a JSON array of scalar values
const PARTIAL_QUERY_STATUS_9 = `
SELECT
    [PT].[ProductTemplateId], [SubProductId], [NumberViews], [ColorCode], [HasLogo], [Orientation], [TemplateStatus360],
    (
      SELECT DISTINCT [CPT].[ClientId] AS [value]
      FROM [S360_aa].[ClientProductTemplate] [CPT]
      WHERE [CPT].[ProductTemplateID] = [PT].[ProductTemplateID]
      FOR JSON PATH
    ) AS [UserIdsJson]
FROM [S360_aa].[ProductTemplate] [PT]
WHERE [PT].[TemplateStatus360] = 9
`;

const FULL_QUERY_STATUS_1 = `
SELECT
    [PT].[SubProductID],
    [PT].[Code],
    [PT].[Name],
    [PT].[NumberViews],
    [PT].[ColorCode],
    [PT].[HasLogo],
    [PT].[TemplateXML],
    [PT].[Orientation],
    [PT].[CreateDate],
    [PT].[TemplateStatus360],
    [PT].[UnitUseValue],
    [PT].[ExclusiveUseValue],
    [PT].[FixValue],
    [PT].[TemplateAditionalInfo],
    [PT].[DesignerID],
    [PT].[CloneID],
    [PT].[FrontSideID],
    [PT].[BackSideID],
    [PT].[ExternalTemplateID],
    [PT].[LastUpdateDate],
    [PT].[ProductTemplateTypeID],
    [PT].[NumberOfUsesFree],
    [PT].[NumberOfUsesPromotion],
    [PT].[NumberOfUsesBasic],
    [PT].[NumberOfUsesPremium],
    [PT].[TemplateRequestID],
    [PT].[MasterColorHex],
    [PT].[Flags],
    [PT].[TemplateReplicateID],
    [PT].[IsGenericTemplate],
    [PT].[ProductTemplateID],
    [PT].[TemplateSyncType],
    [PT].[CreatedDateUtc],
    [PT].[UpdatedDateUtc],
    [PT].[KitId],
    [PT].[CountryVisibilityID],
    [PT].[DocumentID],
    [PT].[PreviewDate]
FROM [S360_aa].[ProductTemplate] [PT]
WHERE [PT].[TemplateStatus360] = 1
`;

// Aggregate all owners per template into a JSON array of scalar values
const FULL_QUERY_STATUS_9 = `
SELECT
    [PT].[SubProductID],
    [PT].[Code],
    [PT].[Name],
    [PT].[NumberViews],
    [PT].[ColorCode],
    [PT].[HasLogo],
    [PT].[TemplateXML],
    [PT].[Orientation],
    [PT].[CreateDate],
    [PT].[TemplateStatus360],
    [PT].[UnitUseValue],
    [PT].[ExclusiveUseValue],
    [PT].[FixValue],
    [PT].[TemplateAditionalInfo],
    [PT].[DesignerID],
    [PT].[CloneID],
    [PT].[FrontSideID],
    [PT].[BackSideID],
    [PT].[ExternalTemplateID],
    [PT].[LastUpdateDate],
    [PT].[ProductTemplateTypeID],
    [PT].[NumberOfUsesFree],
    [PT].[NumberOfUsesPromotion],
    [PT].[NumberOfUsesBasic],
    [PT].[NumberOfUsesPremium],
    [PT].[TemplateRequestID],
    [PT].[MasterColorHex],
    [PT].[Flags],
    [PT].[TemplateReplicateID],
    [PT].[IsGenericTemplate],
    [PT].[ProductTemplateID],
    [PT].[TemplateSyncType],
    [PT].[CreatedDateUtc],
    [PT].[UpdatedDateUtc],
    [PT].[KitId],
    [PT].[CountryVisibilityID],
    [PT].[DocumentID],
    [PT].[PreviewDate],
    (
      SELECT DISTINCT [CPT].[ClientId] AS [value]
      FROM [S360_aa].[ClientProductTemplate] [CPT]
      WHERE [CPT].[ProductTemplateID] = [PT].[ProductTemplateID]
      FOR JSON PATH
    ) AS [UserIdsJson]
FROM [S360_aa].[ProductTemplate] [PT]
WHERE [PT].[TemplateStatus360] = 9
`;

function parseUserIds(row) {
  if (!row.UserIdsJson) return [];
  try {
    const parsed = JSON.parse(row.UserIdsJson);
    if (Array.isArray(parsed)) return parsed.map((x) => x.value).filter((v) => v !== null && v !== undefined);
  } catch (_) {
    return [];
  }
  return [];
}

function buildFullDoc(row, includeUserIds) {
  const base = {
    template_id: row.ProductTemplateID,
    subproduct_id: row.SubProductID ?? null,
    code: row.Code ?? null,
    name: row.Name ?? null,
    views: row.NumberViews ?? null,
    color: row.ColorCode ?? null,
    has_logo: row.HasLogo === null ? null : Boolean(row.HasLogo),
    template_xml: row.TemplateXML ?? null,
    orientation: row.Orientation ?? null,
    create_date: row.CreateDate ?? null,
    template_status: row.TemplateStatus360,
    unit_use_value: row.UnitUseValue ?? null,
    exclusive_use_value: row.ExclusiveUseValue ?? null,
    fix_value: row.FixValue ?? null,
    template_additional_info: row.TemplateAditionalInfo ?? null,
    designer_id: row.DesignerID ?? null,
    clone_id: row.CloneID ?? null,
    front_side_id: row.FrontSideID ?? null,
    back_side_id: row.BackSideID ?? null,
    external_template_id: row.ExternalTemplateID ?? null,
    last_update_date: row.LastUpdateDate ?? null,
    product_template_type_id: row.ProductTemplateTypeID ?? null,
    number_of_uses_free: row.NumberOfUsesFree ?? null,
    number_of_uses_promotion: row.NumberOfUsesPromotion ?? null,
    number_of_uses_basic: row.NumberOfUsesBasic ?? null,
    number_of_uses_premium: row.NumberOfUsesPremium ?? null,
    template_request_id: row.TemplateRequestID ?? null,
    master_color_hex: row.MasterColorHex ?? null,
    flags: row.Flags ?? null,
    template_replicate_id: row.TemplateReplicateID ?? null,
    is_generic_template: row.IsGenericTemplate === null ? null : Boolean(row.IsGenericTemplate),
    template_sync_type: row.TemplateSyncType ?? null,
    created_date_utc: row.CreatedDateUtc ?? null,
    updated_date_utc: row.UpdatedDateUtc ?? null,
    kit_id: row.KitId ?? null,
    country_visibility_id: row.CountryVisibilityID ?? null,
    document_id: row.DocumentID ?? null,
    preview_date: row.PreviewDate ?? null,
  };
  if (includeUserIds) base.user_ids = parseUserIds(row);
  else base.user_ids = [];
  return base;
}

function buildPartialDoc(row, includeUserIds) {
  const base = {
    template_id: row.ProductTemplateId ?? row.ProductTemplateID,
    subproduct_id: row.SubProductId ?? row.SubProductID ?? null,
    views: row.NumberViews ?? null,
    color: row.ColorCode ?? null,
    has_logo: row.HasLogo === null ? null : Boolean(row.HasLogo),
    orientation: row.Orientation ?? null,
    template_status: row.TemplateStatus360,
  };
  if (includeUserIds) base.user_ids = parseUserIds(row);
  else base.user_ids = [];
  return base;
}

const FULL_MAPPINGS = {
  properties: {
    template_id: { type: 'long' },
    subproduct_id: { type: 'long' },
    code: { type: 'keyword' },
    name: { type: 'text' },
    views: { type: 'integer' },
    color: { type: 'keyword' },
    has_logo: { type: 'boolean' },
    template_xml: { type: 'text' },
    orientation: { type: 'keyword' },
    create_date: { type: 'date' },
    template_status: { type: 'integer' },
    unit_use_value: { type: 'float' },
    exclusive_use_value: { type: 'float' },
    fix_value: { type: 'float' },
    template_additional_info: { type: 'text' },
    designer_id: { type: 'long' },
    clone_id: { type: 'long' },
    front_side_id: { type: 'long' },
    back_side_id: { type: 'long' },
    external_template_id: { type: 'keyword' },
    last_update_date: { type: 'date' },
    product_template_type_id: { type: 'integer' },
    number_of_uses_free: { type: 'integer' },
    number_of_uses_promotion: { type: 'integer' },
    number_of_uses_basic: { type: 'integer' },
    number_of_uses_premium: { type: 'integer' },
    template_request_id: { type: 'long' },
    master_color_hex: { type: 'keyword' },
    flags: { type: 'integer' },
    template_replicate_id: { type: 'long' },
    is_generic_template: { type: 'boolean' },
    template_sync_type: { type: 'integer' },
    created_date_utc: { type: 'date' },
    updated_date_utc: { type: 'date' },
    kit_id: { type: 'long' },
    country_visibility_id: { type: 'integer' },
    document_id: { type: 'long' },
    preview_date: { type: 'date' },
    user_id: { type: 'long' },
    user_ids: { type: 'long' },
  },
};

const OPTIMIZED_MAPPINGS = {
  properties: {
    template_id: { type: 'long' },
    subproduct_id: { type: 'long' },
    code: { type: 'keyword', index: false },
    name: { type: 'text', index: false },
    views: { type: 'integer' },
    color: { type: 'keyword' },
    has_logo: { type: 'boolean', index: false },
    template_xml: { type: 'text', index: false },
    orientation: { type: 'keyword' },
    create_date: { type: 'date', index: false },
    template_status: { type: 'integer' },
    unit_use_value: { type: 'float', index: false },
    exclusive_use_value: { type: 'float', index: false },
    fix_value: { type: 'float', index: false },
    template_additional_info: { type: 'text', index: false },
    designer_id: { type: 'long', index: false },
    clone_id: { type: 'long', index: false },
    front_side_id: { type: 'long', index: false },
    back_side_id: { type: 'long', index: false },
    external_template_id: { type: 'keyword', index: false },
    last_update_date: { type: 'date', index: false },
    product_template_type_id: { type: 'integer', index: false },
    number_of_uses_free: { type: 'integer', index: false },
    number_of_uses_promotion: { type: 'integer', index: false },
    number_of_uses_basic: { type: 'integer', index: false },
    number_of_uses_premium: { type: 'integer', index: false },
    template_request_id: { type: 'long', index: false },
    master_color_hex: { type: 'keyword', index: false },
    flags: { type: 'integer', index: false },
    template_replicate_id: { type: 'long', index: false },
    is_generic_template: { type: 'boolean', index: false },
    template_sync_type: { type: 'integer', index: false },
    created_date_utc: { type: 'date', index: false },
    updated_date_utc: { type: 'date', index: false },
    kit_id: { type: 'long', index: false },
    country_visibility_id: { type: 'integer', index: false },
    document_id: { type: 'text', index: false },
    preview_date: { type: 'date', index: false },
    user_id: { type: 'long', index: false },
    user_ids: { type: 'long' },
  },
};

const PARTIAL_MAPPINGS = {
  properties: {
    template_id: { type: 'long' },
    subproduct_id: { type: 'long' },
    views: { type: 'integer' },
    color: { type: 'keyword' },
    has_logo: { type: 'boolean' },
    orientation: { type: 'keyword' },
    template_status: { type: 'integer' },
    user_id: { type: 'long' },
    user_ids: { type: 'long' },
  },
};

const MODE_DEFS = {
  full: {
    defaultIndex: 'product_templates_full',
    queries: { status1: FULL_QUERY_STATUS_1, status9: FULL_QUERY_STATUS_9 },
    mappings: FULL_MAPPINGS,
    toDoc1: (row) => buildFullDoc(row, false),
    toDoc9: (row) => buildFullDoc(row, true),
  },
  optimized: {
    defaultIndex: 'product_templates_mixed',
    queries: { status1: FULL_QUERY_STATUS_1, status9: FULL_QUERY_STATUS_9 },
    mappings: OPTIMIZED_MAPPINGS,
    toDoc1: (row) => buildFullDoc(row, false),
    toDoc9: (row) => buildFullDoc(row, true),
  },
  partial: {
    defaultIndex: 'product_templates',
    queries: { status1: PARTIAL_QUERY_STATUS_1, status9: PARTIAL_QUERY_STATUS_9 },
    mappings: PARTIAL_MAPPINGS,
    toDoc1: (row) => buildPartialDoc(row, false),
    toDoc9: (row) => buildPartialDoc(row, true),
  },
};

function getMode() {
  const argMode = process.argv.find((a) => ['--full', '--partial', '--optimized'].includes(a));
  if (argMode === '--full') return 'full';
  if (argMode === '--partial') return 'partial';
  if (argMode === '--optimized') return 'optimized';
  return process.env.OPENSEARCH_MODE || 'optimized';
}

const mode = getMode();
const modeDef = MODE_DEFS[mode] || MODE_DEFS.optimized;
const TARGET_INDEX = process.env.OPENSEARCH_INDEX || modeDef.defaultIndex;
const QUERY_STATUS_1 = modeDef.queries.status1;
const QUERY_STATUS_9 = modeDef.queries.status9;

function createOpenSearchClient() {
  return new Client({
    node: config.osNode,
    auth: {
      username: config.osUsername,
      password: config.osPassword,
    },
    ssl: { rejectUnauthorized: false }, // allow self-signed in local dev
  });
}

async function ensureIndex(client, indexName, mappings) {
  const exists = await client.indices.exists({ index: indexName });
  if (exists.body === true || exists === true) return;

  await client.indices.create({
    index: indexName,
    body: {
      settings: {
        number_of_shards: 1,
        number_of_replicas: 0,
      },
      mappings,
    },
  });
}

function toDocumentStatus1(row) {
  return modeDef.toDoc1(row);
}

function toDocumentStatus9(row) {
  return modeDef.toDoc9(row);
}

async function bulkIndex(client, rows) {
  if (!rows.length) return { items: 0, errors: 0 };

  const body = [];
  for (const row of rows) {
    const id = String(row.ProductTemplateID ?? row.ProductTemplateId);
    body.push({ index: { _index: TARGET_INDEX, _id: id } });
    body.push(row.__doc__);
  }

  const response = await client.bulk({ refresh: false, body });

  let errorCount = 0;
  const items = Array.isArray(response.body?.items)
    ? response.body.items
    : Array.isArray(response.items)
    ? response.items
    : [];
  for (const item of items) {
    const action = item.index || item.create || item.update || item.delete;
    if (action && action.error) {
      errorCount += 1;
      // Log a small sample of errors
      if (errorCount <= 5) {
        // eslint-disable-next-line no-console
        console.error('Bulk item error:', action.error);
      }
    }
  }

  return { items: rows.length, errors: errorCount };
}

// Note: We stream rows directly inside run() using mssql request events

async function run() {
  // eslint-disable-next-line no-console
  console.log(`Starting MSSQL → OpenSearch ETL (mode: ${mode}, index: ${TARGET_INDEX})`);
  const pool = new sql.ConnectionPool({
    server: config.sqlServer,
    database: config.sqlDatabase,
    user: config.sqlUser,
    password: config.sqlPassword,
    options: {
      encrypt: config.sqlEncrypt,
      trustServerCertificate: config.sqlTrustServerCertificate,
      enableArithAbort: true,
    },
    pool: { min: 0, max: 5, idleTimeoutMillis: 30000 },
  });

  const osClient = createOpenSearchClient();

  async function processStreamed(queryText, toDocFn) {
    let processed = 0;
    let errors = 0;
    const request = new sql.Request(pool);
    request.stream = true;
    const batch = [];

    await new Promise((resolve, reject) => {
      request.on('row', async (row) => {
        // shape the document now
        row.__doc__ = toDocFn(row);
        batch.push(row);
        if (batch.length >= config.batchSize) {
          request.pause();
          try {
            const result = await bulkIndex(osClient, batch.splice(0, batch.length));
            processed += result.items;
            errors += result.errors;
            // eslint-disable-next-line no-console
            console.log(`Indexed ${processed} docs (errors: ${errors})...`);
          } catch (e) {
            // eslint-disable-next-line no-console
            console.error('Bulk index error:', e);
          } finally {
            request.resume();
          }
        }
      });
      request.on('error', (err) => reject(err));
      request.on('done', async () => {
        try {
          if (batch.length) {
            const result = await bulkIndex(osClient, batch.splice(0, batch.length));
            processed += result.items;
            errors += result.errors;
          }
          resolve();
        } catch (e) {
          reject(e);
        }
      });

      request.query(queryText).catch(reject);
    });

    return { processed, errors };
  }

  try {
    await pool.connect();
    await ensureIndex(osClient, TARGET_INDEX, modeDef.mappings);
    let grandTotal = 0;
    let grandErrors = 0;

    // Process status=1 (no join, user_ids empty)
    const r1 = await processStreamed(QUERY_STATUS_1, toDocumentStatus1);
    grandTotal += r1.processed;
    grandErrors += r1.errors;
    // eslint-disable-next-line no-console
    console.log(`Status=1 done. Indexed ${r1.processed} docs (errors: ${r1.errors}).`);

    // Process status=9 (aggregated user_ids)
    const r9 = await processStreamed(QUERY_STATUS_9, toDocumentStatus9);
    grandTotal += r9.processed;
    grandErrors += r9.errors;
    // eslint-disable-next-line no-console
    console.log(`Status=9 done. Indexed ${r9.processed} docs (errors: ${r9.errors}).`);

    // eslint-disable-next-line no-console
    console.log(`Completed. Indexed ${grandTotal} docs. Errors: ${grandErrors}.`);
  } catch (err) {
    // eslint-disable-next-line no-console
    console.error('ETL failed:', err);
    process.exitCode = 1;
  } finally {
    await sql.close();
  }
}

if (require.main === module) {
  run();
}


