import 'dotenv/config';
import crypto from 'crypto';
import express from 'express';
import fs from 'fs';
import path from 'path';
import { createServer as createViteServer } from 'vite';
import type {
  CropId,
  DailyAnalyticsPoint,
  GrowthStage,
  OperatingMode,
  PumpState,
  SystemSnapshot,
  TelemetryReading,
  WeatherData,
} from './src/types/irrigation.ts';
import {
  createOperatorSession,
  getActiveDeviceApiKey,
  hasPasscodeConfigured,
  hashPasscode,
  isValidOperatorSession,
  loadState,
  revokeOperatorSession,
  saveState,
  verifyDeviceApiKey,
  verifyOperatorPasscode,
} from './server/store.ts';
import {
  applyManualPumpCommand,
  evaluateDryRunSample,
  evaluateHardwareSafetyAndPump,
  isHardwareOnline,
} from './server/safetyController.ts';
import { fetchLiveWeather, searchLocations } from './server/weatherService.ts';
import { generateAiIrrigationRecommendation } from './server/aiService.ts';

const PORT = 3000;
const state = loadState();

let latestWeather: WeatherData | null = null;
let latestWeatherError: string | null = null;

// SSE client registry
const sseClients = new Set<express.Response>();

function extractBearerToken(req: express.Request): string | null {
  const authHeader = req.headers.authorization;
  if (typeof authHeader === 'string' && authHeader.startsWith('Bearer ')) {
    return authHeader.slice(7).trim();
  }
  return null;
}

function requireOperatorAuth(req: express.Request, res: express.Response, next: express.NextFunction) {
  const token = extractBearerToken(req);
  if (!isValidOperatorSession(token)) {
    res.status(401).json({ error: 'Operator authentication required to perform control or configuration changes.' });
    return;
  }
  next();
}

function computeAnalytics() {
  const events = state.irrigationEvents;
  let totalWaterUsedLiters = 0;
  let totalWaterSavedLiters = 0;
  let rainDeferredCount = 0;
  let autoCyclesCount = 0;
  let safetyStopsCount = 0;

  const dailyMap = new Map<string, DailyAnalyticsPoint>();

  for (const evt of events) {
    totalWaterUsedLiters += evt.water_used_liters || 0;
    totalWaterSavedLiters += evt.water_saved_liters || 0;
    if (evt.outcome === 'deferred_rain') rainDeferredCount += 1;
    if (evt.mode === 'AUTO' && (evt.outcome === 'completed' || evt.outcome === 'running')) autoCyclesCount += 1;
    if (evt.outcome === 'safety_stopped') safetyStopsCount += 1;

    const dateKey = evt.started_at.slice(0, 10);
    const existing = dailyMap.get(dateKey) ?? { date: dateKey, usedLiters: 0, savedLiters: 0, cycles: 0 };
    existing.usedLiters = Number((existing.usedLiters + (evt.water_used_liters || 0)).toFixed(2));
    existing.savedLiters = Number((existing.savedLiters + (evt.water_saved_liters || 0)).toFixed(2));
    if (evt.outcome !== 'deferred_rain' && evt.outcome !== 'blocked_safety') {
      existing.cycles += 1;
    }
    dailyMap.set(dateKey, existing);
  }

  // Also include hardware flow total if sensor reports higher cumulative volume
  if (state.latestHardware?.total_liters && state.latestHardware.total_liters > totalWaterUsedLiters) {
    totalWaterUsedLiters = state.latestHardware.total_liters;
  }

  const dailyUsage = Array.from(dailyMap.values())
    .sort((a, b) => a.date.localeCompare(b.date))
    .slice(-14);

  return {
    totalWaterUsedLiters: Number(totalWaterUsedLiters.toFixed(1)),
    totalWaterSavedLiters: Number(totalWaterSavedLiters.toFixed(1)),
    rainDeferredCount,
    autoCyclesCount,
    safetyStopsCount,
    dailyUsage,
  };
}

function buildSnapshot(operatorAuthenticated = false): SystemSnapshot {
  const nowMs = Date.now();
  const online = isHardwareOnline(state, nowMs);
  const lastSeenAt = state.latestHardware?.received_at ?? null;
  const secondsSinceLastSeen = lastSeenAt
    ? Math.max(0, Math.round((nowMs - new Date(lastSeenAt).getTime()) / 1000))
    : null;

  return {
    serverTime: new Date(nowMs).toISOString(),
    device: {
      device_id: state.deviceId,
      online,
      last_seen_at: lastSeenAt,
      seconds_since_last_seen: secondsSinceLastSeen,
      heartbeat_timeout_seconds: state.safetyConfig.heartbeat_timeout_seconds,
      sensor_errors: state.latestHardware?.sensor_errors ?? [],
      latest_hardware: state.latestHardware,
      latest_test_sample: state.latestTestSample,
      test_dry_run: state.testDryRun,
    },
    pump: { ...state.pump },
    activeCropId: state.activeCropId,
    activeCrop: state.crops[state.activeCropId],
    crops: state.crops,
    safetyConfig: state.safetyConfig,
    location: state.location,
    weather: latestWeather,
    weatherError: latestWeatherError,
    latestAiRecommendation: state.aiRecommendationsHistory[0] ?? null,
    aiRecommendationsHistory: state.aiRecommendationsHistory.slice(0, 12),
    hardwareHistory: state.hardwareHistory.slice(-120),
    testSampleHistory: state.testSampleHistory.slice(-60),
    irrigationEvents: state.irrigationEvents.slice(0, 60),
    analytics: computeAnalytics(),
    auth: {
      hasPasscodeConfigured: hasPasscodeConfigured(state),
      envPasscodeActive: Boolean(process.env.OPERATOR_PASSCODE?.trim()),
      envDeviceKeyActive: Boolean(process.env.ESP32_DEVICE_KEY?.trim()),
      operatorAuthenticated,
    },
  };
}

function broadcastSnapshot() {
  if (sseClients.size === 0) return;
  for (const client of sseClients) {
    const isAuth = Boolean((client as express.Response & { operatorAuthed?: boolean }).operatorAuthed);
    const payload = JSON.stringify(buildSnapshot(isAuth));
    client.write(`data: ${payload}\n\n`);
  }
}

function validateTelemetryPayload(body: unknown): {
  valid: boolean;
  error?: string;
  reading?: Omit<TelemetryReading, 'id' | 'received_at' | 'data_source'>;
} {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return { valid: false, error: 'JSON object body required.' };
  }
  const b = body as Record<string, unknown>;

  const deviceId = typeof b.device_id === 'string' ? b.device_id.trim() : '';
  if (!/^[a-zA-Z0-9_-]{2,64}$/.test(deviceId)) {
    return { valid: false, error: 'device_id must be 2–64 alphanumeric, underscore, or hyphen characters.' };
  }

  const soilMoisture = Number(b.soil_moisture);
  if (!Number.isFinite(soilMoisture) || soilMoisture < 0 || soilMoisture > 100) {
    return { valid: false, error: 'soil_moisture must be a finite number between 0 and 100.' };
  }

  const temperature = Number(b.temperature);
  if (!Number.isFinite(temperature) || temperature < -40 || temperature > 85) {
    return { valid: false, error: 'temperature must be a finite number between -40 and 85 °C.' };
  }

  const humidity = Number(b.humidity);
  if (!Number.isFinite(humidity) || humidity < 0 || humidity > 100) {
    return { valid: false, error: 'humidity must be a finite number between 0 and 100 %.' };
  }

  if (typeof b.rain_detected !== 'boolean') {
    return { valid: false, error: 'rain_detected must be a boolean.' };
  }

  const waterLevel = Number(b.water_level);
  if (!Number.isFinite(waterLevel) || waterLevel < 0 || waterLevel > 100) {
    return { valid: false, error: 'water_level must be a finite number between 0 and 100 %.' };
  }

  let flowRateLpm: number | undefined;
  if (b.flow_rate_lpm !== undefined && b.flow_rate_lpm !== null) {
    const val = Number(b.flow_rate_lpm);
    if (!Number.isFinite(val) || val < 0 || val > 200) {
      return { valid: false, error: 'flow_rate_lpm must be between 0 and 200 L/min.' };
    }
    flowRateLpm = Number(val.toFixed(2));
  }

  let totalLiters: number | undefined;
  if (b.total_liters !== undefined && b.total_liters !== null) {
    const val = Number(b.total_liters);
    if (!Number.isFinite(val) || val < 0 || val > 1_000_000) {
      return { valid: false, error: 'total_liters must be a non-negative number.' };
    }
    totalLiters = Number(val.toFixed(2));
  }

  let pumpState: PumpState | undefined;
  if (b.pump_state !== undefined && b.pump_state !== null) {
    if (b.pump_state !== 'ON' && b.pump_state !== 'OFF') {
      return { valid: false, error: 'pump_state must be "ON" or "OFF".' };
    }
    pumpState = b.pump_state;
  }

  const sensorErrors: string[] = [];
  if (Array.isArray(b.sensor_errors)) {
    for (const errItem of b.sensor_errors.slice(0, 10)) {
      if (typeof errItem === 'string' && /^[A-Z0-9_ -]{2,64}$/i.test(errItem.trim())) {
        sensorErrors.push(errItem.trim());
      }
    }
  }

  let timestamp = new Date().toISOString();
  if (typeof b.timestamp === 'string' && b.timestamp.trim().length > 0) {
    const parsed = new Date(b.timestamp.trim());
    if (Number.isNaN(parsed.getTime())) {
      return { valid: false, error: 'timestamp must be a valid ISO-8601 date string.' };
    }
    timestamp = parsed.toISOString();
  }

  return {
    valid: true,
    reading: {
      device_id: deviceId,
      soil_moisture: Number(soilMoisture.toFixed(1)),
      temperature: Number(temperature.toFixed(1)),
      humidity: Number(humidity.toFixed(1)),
      rain_detected: b.rain_detected,
      water_level: Number(waterLevel.toFixed(1)),
      flow_rate_lpm: flowRateLpm,
      total_liters: totalLiters,
      pump_state: pumpState,
      sensor_errors: sensorErrors,
      timestamp,
    },
  };
}

async function refreshWeatherSafe(force = false) {
  try {
    latestWeather = await fetchLiveWeather(state.location, force);
    latestWeatherError = null;
  } catch (err) {
    latestWeatherError = err instanceof Error ? err.message : 'Unable to fetch weather forecast';
  }
}

async function startServer() {
  const app = express();
  app.use(express.json({ limit: '64kb' }));

  // Initial weather hydration and hardware safety check
  await refreshWeatherSafe(false);
  evaluateHardwareSafetyAndPump(state, latestWeather);
  saveState(state);

  // Periodic 5-second watchdog for ESP32 heartbeat loss & max pump runtime
  setInterval(() => {
    const prevPumpState = state.pump.state;
    const prevOnline = state.pump.can_activate_physical_pump;
    evaluateHardwareSafetyAndPump(state, latestWeather);
    if (state.pump.state !== prevPumpState || state.pump.can_activate_physical_pump !== prevOnline || state.pump.state === 'ON') {
      saveState(state);
      broadcastSnapshot();
    }
  }, 5000);

  // Periodic 10-minute weather sync
  setInterval(async () => {
    await refreshWeatherSafe(false);
    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();
  }, 10 * 60 * 1000);

  // Health check
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, server_time: new Date().toISOString() });
  });

  // Full state snapshot
  app.get('/api/state', (req, res) => {
    const authed = isValidOperatorSession(extractBearerToken(req));
    res.json(buildSnapshot(authed));
  });

  // SSE real-time stream
  app.get('/api/stream', (req, res) => {
    const token = typeof req.query.token === 'string' ? req.query.token : extractBearerToken(req);
    const authed = isValidOperatorSession(token);
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders();

    (res as express.Response & { operatorAuthed?: boolean }).operatorAuthed = authed;
    sseClients.add(res);
    res.write(`data: ${JSON.stringify(buildSnapshot(authed))}\n\n`);

    const keepAlive = setInterval(() => {
      res.write(': keepalive\n\n');
    }, 25000);

    req.on('close', () => {
      clearInterval(keepAlive);
      sseClients.delete(res);
    });
  });

  // Operator Auth endpoints
  app.post('/api/auth/setup', (req, res) => {
    if (hasPasscodeConfigured(state)) {
      res.status(409).json({ error: 'Operator passcode is already configured. Please sign in.' });
      return;
    }
    const passcode = typeof req.body?.passcode === 'string' ? req.body.passcode.trim() : '';
    if (passcode.length < 4 || passcode.length > 64) {
      res.status(400).json({ error: 'Passcode must be between 4 and 64 characters.' });
      return;
    }
    state.operatorPasscodeHash = hashPasscode(passcode);
    saveState(state);
    const token = createOperatorSession();
    res.json({ ok: true, token });
  });

  app.post('/api/auth/login', (req, res) => {
    if (!hasPasscodeConfigured(state)) {
      res.status(400).json({ error: 'No operator passcode configured yet. Complete initial setup first.' });
      return;
    }
    const passcode = typeof req.body?.passcode === 'string' ? req.body.passcode.trim() : '';
    if (!passcode || !verifyOperatorPasscode(passcode, state)) {
      res.status(401).json({ error: 'Invalid operator passcode.' });
      return;
    }
    const token = createOperatorSession();
    res.json({ ok: true, token });
  });

  app.post('/api/auth/logout', (req, res) => {
    revokeOperatorSession(extractBearerToken(req));
    res.json({ ok: true });
  });

  // Device key inspection & rotation (operator authenticated only)
  app.get('/api/device/key', requireOperatorAuth, (_req, res) => {
    res.json({
      device_id: state.deviceId,
      device_api_key: getActiveDeviceApiKey(state),
      managed_by_env: Boolean(process.env.ESP32_DEVICE_KEY?.trim()),
    });
  });

  app.post('/api/device/rotate-key', requireOperatorAuth, (_req, res) => {
    if (process.env.ESP32_DEVICE_KEY?.trim()) {
      res.status(409).json({
        error: 'ESP32_DEVICE_KEY is managed via environment Secrets. Update it in Settings > Secrets.',
      });
      return;
    }
    state.deviceApiKey = crypto.randomBytes(20).toString('hex');
    saveState(state);
    res.json({ ok: true, device_api_key: state.deviceApiKey });
  });

  // =========================================================================
  // REAL ESP32 HARDWARE TELEMETRY ENDPOINT (Secured by X-Device-Key)
  // =========================================================================
  app.post('/api/iot/telemetry', (req, res) => {
    const providedKey =
      (typeof req.headers['x-device-key'] === 'string' ? req.headers['x-device-key'] : null) ||
      extractBearerToken(req);

    if (!verifyDeviceApiKey(providedKey, state)) {
      res.status(401).json({
        ok: false,
        error: 'Invalid or missing X-Device-Key header.',
      });
      return;
    }

    const validation = validateTelemetryPayload(req.body);
    if (!validation.valid || !validation.reading) {
      res.status(400).json({ ok: false, error: validation.error });
      return;
    }

    const nowIso = new Date().toISOString();
    const record: TelemetryReading = {
      id: `hw_${crypto.randomUUID().slice(0, 8)}`,
      ...validation.reading,
      received_at: nowIso,
      data_source: 'hardware',
    };

    state.deviceId = record.device_id;
    state.latestHardware = record;
    state.hardwareHistory.push(record);
    if (state.hardwareHistory.length > 500) {
      state.hardwareHistory = state.hardwareHistory.slice(-500);
    }

    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();

    const activeCrop = state.crops[state.activeCropId];
    res.json({
      ok: true,
      received_at: nowIso,
      device_id: state.deviceId,
      pump_command: state.pump.state,
      mode: state.pump.mode,
      safety_lockout: state.pump.safety_lockout,
      safety_reasons: state.pump.safety_reasons,
      max_runtime_seconds: state.pump.max_runtime_seconds,
      crop_thresholds: {
        crop: activeCrop.name,
        stage: activeCrop.activeStage,
        min_moisture_pct: activeCrop.min_moisture_pct,
        target_moisture_pct: activeCrop.target_moisture_pct,
      },
      next_poll_ms: 5000,
    });
  });

  // ESP32 Command Polling Endpoint (Secured by X-Device-Key)
  app.get('/api/iot/command', (req, res) => {
    const providedKey =
      (typeof req.headers['x-device-key'] === 'string' ? req.headers['x-device-key'] : null) ||
      extractBearerToken(req);

    if (!verifyDeviceApiKey(providedKey, state)) {
      res.status(401).json({ ok: false, error: 'Invalid or missing X-Device-Key header.' });
      return;
    }

    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);

    res.json({
      ok: true,
      device_id: state.deviceId,
      pump_command: state.pump.state,
      mode: state.pump.mode,
      safety_lockout: state.pump.safety_lockout,
      safety_reasons: state.pump.safety_reasons,
      max_runtime_seconds: state.pump.max_runtime_seconds,
      runtime_seconds: state.pump.runtime_seconds,
      server_time: new Date().toISOString(),
    });
  });

  // =========================================================================
  // EXPLICIT ESP32 TESTING MODE ENDPOINT (Isolated from real hardware stream)
  // =========================================================================
  app.post('/api/iot/test-sample', (req, res) => {
    const validation = validateTelemetryPayload(req.body);
    if (!validation.valid || !validation.reading) {
      res.status(400).json({ ok: false, error: validation.error });
      return;
    }

    const nowIso = new Date().toISOString();
    const sampleRecord: TelemetryReading = {
      id: `test_${crypto.randomUUID().slice(0, 8)}`,
      ...validation.reading,
      received_at: nowIso,
      data_source: 'test_sample',
    };

    const activeCrop = state.crops[state.activeCropId];
    const dryRun = evaluateDryRunSample(sampleRecord, activeCrop, state.safetyConfig, latestWeather);

    state.latestTestSample = sampleRecord;
    state.testDryRun = dryRun;
    state.testSampleHistory.push(sampleRecord);
    if (state.testSampleHistory.length > 200) {
      state.testSampleHistory = state.testSampleHistory.slice(-200);
    }

    saveState(state);
    broadcastSnapshot();

    res.json({
      ok: true,
      sample: sampleRecord,
      dry_run_evaluation: dryRun,
      note: 'Stored strictly as ESP32 Testing Mode sample data. Physical pump relay was NOT actuated.',
    });
  });

  app.delete('/api/iot/test-sample', requireOperatorAuth, (_req, res) => {
    state.latestTestSample = null;
    state.testDryRun = null;
    state.testSampleHistory = [];
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true });
  });

  // Pump Control & Operating Mode (Operator Authenticated)
  app.post('/api/pump/mode', requireOperatorAuth, (req, res) => {
    const mode = req.body?.mode;
    if (mode !== 'AUTO' && mode !== 'MANUAL') {
      res.status(400).json({ error: 'mode must be "AUTO" or "MANUAL".' });
      return;
    }
    state.operatingMode = mode as OperatingMode;
    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true, pump: state.pump });
  });

  app.post('/api/pump/control', requireOperatorAuth, (req, res) => {
    const requestedState = req.body?.state;
    if (requestedState !== 'ON' && requestedState !== 'OFF') {
      res.status(400).json({ error: 'state must be "ON" or "OFF".' });
      return;
    }
    const result = applyManualPumpCommand(state, requestedState as PumpState, latestWeather);
    saveState(state);
    broadcastSnapshot();
    if (!result.accepted) {
      res.status(409).json({ ok: false, error: result.message, pump: state.pump });
      return;
    }
    res.json({ ok: true, message: result.message, pump: state.pump });
  });

  // Crop Management (Operator Authenticated)
  app.post('/api/crops/active', requireOperatorAuth, (req, res) => {
    const cropId = req.body?.cropId as CropId;
    const stage = req.body?.stage as GrowthStage | undefined;
    if (!cropId || !state.crops[cropId]) {
      res.status(400).json({ error: 'Valid cropId is required.' });
      return;
    }
    state.activeCropId = cropId;
    const crop = state.crops[cropId];
    if (stage && crop.stages[stage]) {
      crop.activeStage = stage;
      const preset = crop.stages[stage];
      crop.min_moisture_pct = preset.min_moisture_pct;
      crop.target_moisture_pct = preset.target_moisture_pct;
      crop.max_runtime_seconds = preset.max_runtime_seconds;
    }
    evaluateHardwareSafetyAndPump(state, latestWeather);
    if (state.latestTestSample) {
      state.testDryRun = evaluateDryRunSample(state.latestTestSample, crop, state.safetyConfig, latestWeather);
    }
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true, activeCrop: crop });
  });

  app.put('/api/crops/:id', requireOperatorAuth, (req, res) => {
    const cropId = req.params.id as CropId;
    const crop = state.crops[cropId];
    if (!crop) {
      res.status(404).json({ error: 'Crop profile not found.' });
      return;
    }
    const b = req.body as Record<string, unknown>;
    const minM = b.min_moisture_pct !== undefined ? Number(b.min_moisture_pct) : crop.min_moisture_pct;
    const targetM = b.target_moisture_pct !== undefined ? Number(b.target_moisture_pct) : crop.target_moisture_pct;
    const maxRun = b.max_runtime_seconds !== undefined ? Number(b.max_runtime_seconds) : crop.max_runtime_seconds;
    const flowLpm = b.nominal_flow_lpm !== undefined ? Number(b.nominal_flow_lpm) : crop.nominal_flow_lpm;

    if (!Number.isFinite(minM) || minM < 5 || minM > 90) {
      res.status(400).json({ error: 'min_moisture_pct must be between 5 and 90%.' });
      return;
    }
    if (!Number.isFinite(targetM) || targetM <= minM || targetM > 98) {
      res.status(400).json({ error: 'target_moisture_pct must be greater than min_moisture_pct and <= 98%.' });
      return;
    }
    if (!Number.isFinite(maxRun) || maxRun < 30 || maxRun > 1800) {
      res.status(400).json({ error: 'max_runtime_seconds must be between 30 and 1800 seconds.' });
      return;
    }
    if (!Number.isFinite(flowLpm) || flowLpm < 0.5 || flowLpm > 100) {
      res.status(400).json({ error: 'nominal_flow_lpm must be between 0.5 and 100 L/min.' });
      return;
    }

    if (cropId === 'vegetables' && typeof b.name === 'string' && b.name.trim().length >= 2 && b.name.trim().length <= 60) {
      crop.name = b.name.trim();
    }
    if (typeof b.activeStage === 'string' && crop.stages[b.activeStage as GrowthStage]) {
      crop.activeStage = b.activeStage as GrowthStage;
    }

    crop.min_moisture_pct = Math.round(minM);
    crop.target_moisture_pct = Math.round(targetM);
    crop.max_runtime_seconds = Math.round(maxRun);
    crop.nominal_flow_lpm = Number(flowLpm.toFixed(1));

    evaluateHardwareSafetyAndPump(state, latestWeather);
    if (state.latestTestSample) {
      state.testDryRun = evaluateDryRunSample(
        state.latestTestSample,
        state.crops[state.activeCropId],
        state.safetyConfig,
        latestWeather
      );
    }
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true, crop });
  });

  // Safety thresholds configuration
  app.put('/api/safety', requireOperatorAuth, (req, res) => {
    const b = req.body as Record<string, unknown>;
    const minTank = Number(b.min_tank_level_pct ?? state.safetyConfig.min_tank_level_pct);
    const maxRun = Number(b.max_runtime_seconds ?? state.safetyConfig.max_runtime_seconds);
    const cooldown = Number(b.cooldown_seconds ?? state.safetyConfig.cooldown_seconds);
    const rainProb = Number(b.rain_probability_defer_pct ?? state.safetyConfig.rain_probability_defer_pct);
    const rainMm = Number(b.rain_mm_defer ?? state.safetyConfig.rain_mm_defer);
    const hbTimeout = Number(b.heartbeat_timeout_seconds ?? state.safetyConfig.heartbeat_timeout_seconds);

    if (
      !Number.isFinite(minTank) || minTank < 5 || minTank > 50 ||
      !Number.isFinite(maxRun) || maxRun < 30 || maxRun > 1800 ||
      !Number.isFinite(cooldown) || cooldown < 30 || cooldown > 3600 ||
      !Number.isFinite(rainProb) || rainProb < 20 || rainProb > 100 ||
      !Number.isFinite(rainMm) || rainMm < 0.2 || rainMm > 50 ||
      !Number.isFinite(hbTimeout) || hbTimeout < 10 || hbTimeout > 300
    ) {
      res.status(400).json({ error: 'One or more safety parameters are out of valid bounds.' });
      return;
    }

    state.safetyConfig = {
      min_tank_level_pct: Math.round(minTank),
      max_runtime_seconds: Math.round(maxRun),
      cooldown_seconds: Math.round(cooldown),
      rain_probability_defer_pct: Math.round(rainProb),
      rain_mm_defer: Number(rainMm.toFixed(1)),
      heartbeat_timeout_seconds: Math.round(hbTimeout),
    };

    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true, safetyConfig: state.safetyConfig });
  });

  // Live Weather API & Farm Location
  app.get('/api/weather', async (req, res) => {
    const force = req.query.refresh === '1';
    await refreshWeatherSafe(force);
    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();
    if (latestWeatherError && !latestWeather) {
      res.status(502).json({ error: latestWeatherError });
      return;
    }
    res.json({ weather: latestWeather, error: latestWeatherError });
  });

  app.get('/api/weather/search', async (req, res) => {
    const q = typeof req.query.q === 'string' ? req.query.q : '';
    try {
      const results = await searchLocations(q);
      res.json({ results });
    } catch (err) {
      res.status(502).json({ error: err instanceof Error ? err.message : 'Location search failed.' });
    }
  });

  app.post('/api/weather/location', requireOperatorAuth, async (req, res) => {
    const name = typeof req.body?.name === 'string' ? req.body.name.trim() : '';
    const latitude = Number(req.body?.latitude);
    const longitude = Number(req.body?.longitude);
    if (!name || name.length > 120 || !Number.isFinite(latitude) || latitude < -90 || latitude > 90 || !Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
      res.status(400).json({ error: 'Valid location name, latitude, and longitude are required.' });
      return;
    }
    state.location = { name, latitude, longitude };
    await refreshWeatherSafe(true);
    evaluateHardwareSafetyAndPump(state, latestWeather);
    saveState(state);
    broadcastSnapshot();
    res.json({ ok: true, location: state.location, weather: latestWeather, weatherError: latestWeatherError });
  });

  // Google Gemini AI Irrigation Decision Engine
  app.post('/api/ai/recommend', async (req, res) => {
    try {
      const preferSample = req.body?.useSampleData === true;
      const online = isHardwareOnline(state);
      const reading =
        !preferSample && state.latestHardware
          ? state.latestHardware
          : preferSample && state.latestTestSample
          ? state.latestTestSample
          : state.latestHardware ?? state.latestTestSample;

      const recommendation = await generateAiIrrigationRecommendation({
        reading,
        deviceOnline: online,
        crop: state.crops[state.activeCropId],
        safetyConfig: state.safetyConfig,
        weather: latestWeather,
      });

      state.aiRecommendationsHistory.unshift(recommendation);
      if (state.aiRecommendationsHistory.length > 30) {
        state.aiRecommendationsHistory = state.aiRecommendationsHistory.slice(0, 30);
      }
      saveState(state);
      broadcastSnapshot();
      res.json({ ok: true, recommendation });
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'AI irrigation analysis failed.';
      res.status(500).json({ ok: false, error: msg });
    }
  });

  // Vite dev middleware or production static assets
  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      const indexFile = path.join(distPath, 'index.html');
      if (fs.existsSync(indexFile)) {
        res.sendFile(indexFile);
      } else {
        res.status(404).send('Build output not found. Run npm run build first.');
      }
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`TerraPulse IoT server running on http://0.0.0.0:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
