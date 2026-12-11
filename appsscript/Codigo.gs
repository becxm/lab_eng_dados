const BQ_PROJECT_ID = "beca-15";
const BQ_LOCATION = "us-central1";
const BQ_TABLE_FQN = "`beca-15.rebeca_gold.yellow_trips_gold_obt`";
const ORCHESTRATOR_URL = "https://nyc-tlc-orchestrator-oa62ztprqq-uc.a.run.app/ingest-range";
const ORCHESTRATOR_CACHE_SECONDS = 15;

function isAdminUser() {
  return true;
}

function getAuthType() {
  const cc = DataStudioApp.createCommunityConnector();
  return cc.newAuthTypeResponse()
    .setAuthType(cc.AuthType.NONE)
    .build();
}

function getConfig(request) {
  const cc = DataStudioApp.createCommunityConnector();
  const config = cc.getConfig();
  config.setDateRangeRequired(true);
  return config.build();
}

function getFields(request) {
  const cc = DataStudioApp.createCommunityConnector();
  const fields = cc.getFields();
  const types = cc.FieldType;
  const aggregations = cc.AggregationType;

  fields.newDimension()
    .setId("pickup_date")
    .setName("Data da corrida")
    .setType(types.YEAR_MONTH_DAY);

  fields.newDimension()
    .setId("vendor_id")
    .setName("Vendor ID")
    .setType(types.TEXT);

  fields.newDimension()
    .setId("payment_type")
    .setName("Tipo de pagamento")
    .setType(types.TEXT);

  fields.newMetric()
    .setId("total_trips")
    .setName("Total de corridas")
    .setType(types.NUMBER)
    .setAggregation(aggregations.SUM);

  fields.newMetric()
    .setId("total_amount")
    .setName("Valor total")
    .setType(types.CURRENCY_USD)
    .setAggregation(aggregations.SUM);

  return fields;
}

function getSchema(request) {
  return {
    schema: getFields(request).build()
  };
}

function toIsoDate_(yyyymmdd) {
  if (!yyyymmdd) return yyyymmdd;
  const clean = String(yyyymmdd).trim();
  if (clean.length === 8 && /^\d{8}$/.test(clean)) {
    return clean.slice(0, 4) + "-" + clean.slice(4, 6) + "-" + clean.slice(6, 8);
  }
  return clean.slice(0, 10);
}

function triggerOrchestrator_(startDateRaw, endDateRaw) {
  if (!ORCHESTRATOR_URL || ORCHESTRATOR_URL.indexOf("URL-DO-SEU-CLOUD-RUN") !== -1) {
    console.log("ORCHESTRATOR_URL ainda não configurada.");
    return;
  }

  const startIso = toIsoDate_(startDateRaw);
  const endIso = toIsoDate_(endDateRaw);
  const cache = CacheService.getScriptCache();
  const cacheKey = "orchestrator_" + startIso + "_" + endIso;

  if (cache.get(cacheKey)) {
    console.log("Disparo ignorado por cache recente (" + ORCHESTRATOR_CACHE_SECONDS + "s) para:", cacheKey);
    return;
  }
  cache.put(cacheKey, "1", ORCHESTRATOR_CACHE_SECONDS);

  try {
    const payload = {
      start: startIso,
      end: endIso,
      start_date: startIso,
      end_date: endIso,
      run_pipeline: true,
      async: true
    };

    console.log("Enviando POST para orchestrator:", ORCHESTRATOR_URL, JSON.stringify(payload));

    const response = UrlFetchApp.fetch(ORCHESTRATOR_URL, {
      method: "post",
      contentType: "application/json",
      payload: JSON.stringify(payload),
      muteHttpExceptions: true
    });

    console.log(
      "Orchestrator status:",
      response.getResponseCode(),
      response.getContentText()
    );
  } catch (err) {
    cache.remove(cacheKey);
    console.log("Falha ao chamar orchestrator:", err.message);
  }
}

function getData(request) {
  const cc = DataStudioApp.createCommunityConnector();
  console.log("getData request:", JSON.stringify({
    dateRange: request && request.dateRange,
    fields: (request && request.fields || []).map(function (f) { return f.name; }),
    scriptParams: request && request.scriptParams
  }));

  const requestedFieldIds = (request.fields || []).map(function (field) {
    return field.name;
  });

  const requestedFields = getFields(request).forIds(requestedFieldIds);
  const requestedSchema = requestedFields.build();

  if (!request.dateRange || !request.dateRange.startDate || !request.dateRange.endDate) {
    cc.newUserError()
      .setDebugText("dateRange ausente na requisição do Looker Studio.")
      .setText("Selecione um intervalo de datas válido no filtro de período.")
      .throwException();
  }

  const startIso = toIsoDate_(request.dateRange.startDate);
  const endIso = toIsoDate_(request.dateRange.endDate);

  const selectCols = requestedSchema.map(function (field) {
    if (field.name === "pickup_date") {
      return "DATE(pickup_date) AS pickup_date";
    }
    return field.name;
  });

  if (selectCols.length === 0) {
    selectCols.push("DATE(pickup_date) AS pickup_date");
  }

  const sql =
    "SELECT " +
    selectCols.join(", ") +
    " FROM " +
    BQ_TABLE_FQN +
    " WHERE DATE(pickup_date) BETWEEN @start_date AND @end_date";

  const queryRequest = {
    query: sql,
    useLegacySql: false,
    location: BQ_LOCATION,
    queryParameters: [
      {
        name: "start_date",
        parameterType: { type: "DATE" },
        parameterValue: { value: startIso }
      },
      {
        name: "end_date",
        parameterType: { type: "DATE" },
        parameterValue: { value: endIso }
      }
    ]
  };

  let queryResults;
  try {
    queryResults = BigQuery.Jobs.query(queryRequest, BQ_PROJECT_ID);
  } catch (err) {
    cc.newUserError()
      .setDebugText("Erro ao executar query no BigQuery: " + err.message)
      .setText("Falha ao consultar o BigQuery (verifique permissões e a cota diária).")
      .throwException();
  }

  const jobId = queryResults.jobReference.jobId;
  const location = (queryResults.jobReference && queryResults.jobReference.location) || BQ_LOCATION;

  let sleepTimeMs = 500;
  while (!queryResults.jobComplete) {
    Utilities.sleep(sleepTimeMs);
    sleepTimeMs = Math.min(sleepTimeMs * 2, 4000);
    queryResults = BigQuery.Jobs.getQueryResults(BQ_PROJECT_ID, jobId, {
      location: location
    });
  }

  if (queryResults.errors && queryResults.errors.length > 0) {
    cc.newUserError()
      .setDebugText("Erros no resultado do BigQuery: " + JSON.stringify(queryResults.errors))
      .setText("O BigQuery retornou um erro ao buscar os dados do período.")
      .throwException();
  }

  const bqFields = (queryResults.schema && queryResults.schema.fields) || [];
  const colIndex = {};
  bqFields.forEach(function (field, idx) {
    colIndex[field.name] = idx;
  });

  const rows = (queryResults.rows || []).map(function (row) {
    const values = requestedSchema.map(function (field) {
      const idx = colIndex[field.name];
      if (idx === undefined || !row.f[idx]) {
        return null;
      }

      const rawVal = row.f[idx].v;
      if (rawVal === null || rawVal === undefined) {
        return null;
      }

      if (
        field.dataType === "STRING" &&
        field.semantics &&
        field.semantics.semanticType === "YEAR_MONTH_DAY"
      ) {
        return String(rawVal).replace(/-/g, "");
      }

      if (field.dataType === "NUMBER") {
        const num = Number(rawVal);
        return isNaN(num) ? null : num;
      }

      return String(rawVal);
    });

    return { values: values };
  });

  console.log("Consulta Gold concluída. Linhas encontradas:", rows.length, "para", startIso, "->", endIso);

  if (rows.length === 0) {
    triggerOrchestrator_(startIso, endIso);
  }

  return {
    schema: requestedSchema,
    rows: rows
  };
}

  return {
    schema: requestedSchema,
    rows: rows
  };
}
