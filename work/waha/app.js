"use strict";
(() => {
  var __defProp = Object.defineProperty;
  var __defNormalProp = (obj, key, value) => key in obj ? __defProp(obj, key, { enumerable: true, configurable: true, writable: true, value }) : obj[key] = value;
  var __publicField = (obj, key, value) => __defNormalProp(obj, typeof key !== "symbol" ? key + "" : key, value);

  // core/store.ts
  var WahaError = class extends Error {
    constructor(code, message, detail = {}) {
      super(message);
      __publicField(this, "code", code);
      __publicField(this, "detail", detail);
      this.name = code;
    }
  };
  var SlotUnavailableError = class extends WahaError {
    constructor(message = "Slot is no longer available", detail = {}) {
      super("SLOT_UNAVAILABLE", message, detail);
    }
  };
  var ImmutableLedgerError = class extends WahaError {
    constructor() {
      super("LEDGER_IMMUTABLE", "Ledger rows cannot be updated or deleted; post a reversing entry instead");
    }
  };
  var UnbalancedEntryError = class extends WahaError {
    constructor(detail) {
      super("LEDGER_UNBALANCED", "Journal entry does not balance per currency", detail);
    }
  };
  var APPEND_ONLY = /* @__PURE__ */ new Set(["journal_entry", "journal_line", "audit_event", "agent_tool_call"]);
  var TABLES = [
    "country",
    "currency",
    "holiday",
    "tax_rule",
    "party",
    "otp",
    "supplier",
    "listing",
    "unit",
    "reservation",
    "price_rule",
    "commission_rule",
    "commission_change",
    "quote",
    "quote_line",
    "booking",
    "booking_item",
    "payment_intent",
    "refund",
    "idempotency_key",
    "account",
    "journal_entry",
    "journal_line",
    "payout",
    "recon_case",
    "audit_event",
    "outbox_event",
    "notification",
    "agent_tool_call",
    "feedback",
    "pool_slot",
    "settings"
  ];

  // adapters/mem.ts
  var MemStore = class {
    constructor() {
      __publicField(this, "kind", "memory");
      __publicField(this, "data", {});
      __publicField(this, "queue", Promise.resolve());
      for (const t2 of TABLES) this.data[t2] = /* @__PURE__ */ new Map();
    }
    async tx(fn) {
      const run = async () => {
        const snapshot = this.clone();
        const newEntries = /* @__PURE__ */ new Set();
        const tx = this.makeTx(newEntries);
        try {
          const out = await fn(tx);
          this.checkBalances(newEntries);
          return out;
        } catch (e) {
          this.data = snapshot;
          throw e;
        }
      };
      const p = this.queue.then(run, run);
      this.queue = p.catch(() => void 0);
      return p;
    }
    // Single statements outside an explicit transaction run as their own transaction.
    get(t2, id) {
      return this.tx((tx) => tx.get(t2, id));
    }
    find(t2, w, o) {
      return this.tx((tx) => tx.find(t2, w, o));
    }
    insert(t2, r) {
      return this.tx((tx) => tx.insert(t2, r));
    }
    update(t2, id, p) {
      return this.tx((tx) => tx.update(t2, id, p));
    }
    lock(t2, id) {
      return this.tx((tx) => tx.lock(t2, id));
    }
    addPoolSeats(u, s, n, c) {
      return this.tx((tx) => tx.addPoolSeats(u, s, n, c));
    }
    /** Raw dump for the demo's data explorer. */
    dump(table) {
      return [...this.data[table]?.values() ?? []].map((r) => ({ ...r }));
    }
    clone() {
      const out = {};
      for (const [t2, m] of Object.entries(this.data)) out[t2] = new Map([...m].map(([k, v]) => [k, { ...v }]));
      return out;
    }
    table(t2) {
      const m = this.data[t2];
      if (!m) throw new WahaError("NO_TABLE", `Unknown table ${t2}`);
      return m;
    }
    checkBalances(entries) {
      for (const entryId of entries) {
        const sums = {};
        let n = 0;
        for (const l of this.data.journal_line.values()) {
          if (l.entry_id !== entryId) continue;
          n++;
          sums[l.currency] = (sums[l.currency] ?? 0) + l.amount_minor;
        }
        const bad = Object.entries(sums).filter(([, v]) => v !== 0);
        if (n < 2 || bad.length) throw new UnbalancedEntryError({ entry_id: entryId, sums });
      }
    }
    checkOverlap(row, ignoreId) {
      if (row.kind !== "unit" || !["held", "confirmed"].includes(row.status)) return;
      for (const r of this.data.reservation.values()) {
        if (r.id === ignoreId || r.unit_id !== row.unit_id || r.kind !== "unit") continue;
        if (!["held", "confirmed"].includes(r.status)) continue;
        if (r.starts_at < row.ends_at && row.starts_at < r.ends_at) {
          throw new SlotUnavailableError("Overlapping reservation exists", { unit_id: row.unit_id, conflicting: r.id });
        }
      }
    }
    makeTx(newEntries) {
      const self = this;
      const match = (r, w) => !w || Object.entries(w).every(([k, v]) => Array.isArray(v) ? v.includes(r[k]) : v === null ? r[k] == null : r[k] === v);
      return {
        async get(t2, id) {
          const r = self.table(t2).get(id);
          return r ? { ...r } : void 0;
        },
        async lock(t2, id) {
          const r = self.table(t2).get(id);
          return r ? { ...r } : void 0;
        },
        async find(t2, w, o) {
          let rows = [...self.table(t2).values()].filter((r) => match(r, w)).map((r) => ({ ...r }));
          if (o?.orderBy) {
            const k = o.orderBy;
            rows.sort((a, b) => (a[k] < b[k] ? -1 : a[k] > b[k] ? 1 : 0) * (o.desc ? -1 : 1));
          }
          if (o?.limit) rows = rows.slice(0, o.limit);
          return rows;
        },
        async insert(t2, row) {
          const m = self.table(t2);
          if (!row.id) throw new WahaError("NO_ID", `Row for ${t2} needs an id`);
          if (m.has(row.id)) throw new WahaError("DUPLICATE", `Duplicate key ${t2}.${row.id}`, { table: t2, id: row.id });
          if (t2 === "reservation") self.checkOverlap(row);
          if (t2 === "journal_entry") newEntries.add(row.id);
          if (t2 === "journal_line") {
            if (!Number.isInteger(row.amount_minor)) throw new WahaError("NOT_INTEGER", "Money must be integer minor units");
            if (!self.data.journal_entry.has(row.entry_id)) throw new WahaError("FK", "journal_line.entry_id not found");
          }
          m.set(row.id, { ...row });
          return { ...row };
        },
        async update(t2, id, patch) {
          if (APPEND_ONLY.has(t2)) throw new ImmutableLedgerError();
          const m = self.table(t2);
          const cur = m.get(id);
          if (!cur) throw new WahaError("NOT_FOUND", `${t2}.${id} not found`);
          const next = { ...cur, ...patch };
          if (t2 === "reservation") self.checkOverlap(next, id);
          m.set(id, next);
          return { ...next };
        },
        async addPoolSeats(unitId, startsAt, seats, capacity) {
          const m = self.data.pool_slot;
          const id = `${unitId}|${startsAt}`;
          const cur = m.get(id) ?? { id, unit_id: unitId, starts_at: startsAt, capacity, booked: 0 };
          const booked = cur.booked + seats;
          if (booked > cur.capacity || booked < 0) throw new SlotUnavailableError("Not enough seats left", { unit_id: unitId, left: cur.capacity - cur.booked });
          m.set(id, { ...cur, booked });
        }
      };
    }
  };

  // core/calendar.ts
  var COUNTRY_TZ = { AE: 4, OM: 4, SA: 3, QA: 3, KW: 3, BH: 3 };
  var WEEKEND = { AE: [6, 0], SA: [5, 6], QA: [5, 6], KW: [5, 6], BH: [5, 6], OM: [5, 6] };
  function localParts(iso, country) {
    const off = COUNTRY_TZ[country] ?? 4;
    const d = new Date(Date.parse(iso) + off * 36e5);
    return { date: d.toISOString().slice(0, 10), dow: d.getUTCDay(), hour: d.getUTCHours(), minute: d.getUTCMinutes() };
  }
  function localToIso(date, hour, country, minute = 0) {
    const off = COUNTRY_TZ[country] ?? 4;
    const ms = Date.parse(`${date}T00:00:00Z`) + (hour * 60 + minute) * 6e4 - off * 36e5;
    return new Date(ms).toISOString();
  }
  var addHours = (iso, h) => new Date(Date.parse(iso) + h * 36e5).toISOString();
  var hoursBetween = (a, b) => (Date.parse(b) - Date.parse(a)) / 36e5;
  function addDays(date, n) {
    return new Date(Date.parse(`${date}T00:00:00Z`) + n * 864e5).toISOString().slice(0, 10);
  }
  function nextWeekend(fromDate, country) {
    const [w1, w2] = WEEKEND[country] ?? [6, 0];
    for (let i = 0; i < 8; i++) {
      const d = addDays(fromDate, i);
      if ((/* @__PURE__ */ new Date(`${d}T00:00:00Z`)).getUTCDay() === w1) return [d, addDays(d, 1)];
    }
    void w2;
    return [fromDate, addDays(fromDate, 1)];
  }

  // core/money.ts
  var EXPONENT = { AED: 2, SAR: 2, QAR: 2, KWD: 3, BHD: 3, OMR: 3, USD: 2 };
  function exp(cur) {
    const e = EXPONENT[cur];
    if (e === void 0) throw new Error(`Unsupported currency ${cur}`);
    return e;
  }
  var toMinor = (major, cur) => Math.round(major * 10 ** exp(cur));
  var toMajor = (minor, cur) => minor / 10 ** exp(cur);
  function bp(amount, basisPoints) {
    const v = amount * basisPoints / 1e4;
    return v >= 0 ? Math.round(v) : -Math.round(-v);
  }
  function allocate(total, weights) {
    const sum = weights.reduce((a, b) => a + b, 0);
    if (sum === 0) return weights.map(() => 0);
    const sign = total < 0 ? -1 : 1;
    const t2 = Math.abs(total);
    const raw = weights.map((w) => t2 * w / sum);
    const floor = raw.map(Math.floor);
    let rest = t2 - floor.reduce((a, b) => a + b, 0);
    const order = raw.map((r, i) => [r - Math.floor(r), i]).sort((a, b) => b[0] - a[0]);
    for (const [, i] of order) {
      if (rest <= 0) break;
      floor[i]++;
      rest--;
    }
    return floor.map((v) => v * sign);
  }
  function fmt(minor, cur, lang = "en") {
    const e = exp(cur);
    const n = new Intl.NumberFormat(lang === "ar" ? "ar-AE-u-nu-latn" : "en-AE", {
      style: "currency",
      currency: cur,
      minimumFractionDigits: e,
      maximumFractionDigits: e
    }).format(minor / 10 ** e);
    return n;
  }

  // core/payments.ts
  var ProviderUnavailableError = class extends WahaError {
    constructor(retryAfterSeconds = 30) {
      super("PAYMENT_PROVIDER_UNAVAILABLE", "Payment provider is not responding", { retry_after: retryAfterSeconds });
    }
  };
  var PaymentDeclinedError = class extends WahaError {
    constructor() {
      super("PAYMENT_DECLINED", "The card issuer declined the payment");
    }
  };
  var SimPSP = class {
    constructor(now) {
      __publicField(this, "now", now);
      __publicField(this, "mode", "ok");
      /** One-shot: the next settlement report under-reports one capture (reconciliation test). */
      __publicField(this, "tamperNext", false);
      __publicField(this, "feeBp", 250);
      // 2.5% simulated
      __publicField(this, "fixedFeeMinor", 100);
      // AED 1.00 simulated
      __publicField(this, "charges", /* @__PURE__ */ new Map());
      __publicField(this, "refunds", /* @__PURE__ */ new Map());
      __publicField(this, "lines", []);
      __publicField(this, "calls", 0);
    }
    charge(p) {
      this.calls++;
      const prior = this.charges.get(p.key);
      if (prior) return { ...prior, status: "captured", replayed: true };
      if (this.mode === "down") throw new ProviderUnavailableError();
      if (this.mode === "decline") throw new PaymentDeclinedError();
      const provider_ref = `psp_ch_${this.charges.size + 1}_${p.intent_id.slice(-6)}`;
      this.charges.set(p.key, { provider_ref, amount: p.amount });
      const fee = Math.round(p.amount * this.feeBp / 1e4) + this.fixedFeeMinor;
      this.lines.push({ type: "capture", provider_ref, intent_id: p.intent_id, gross: p.amount, fee, net: p.amount - fee, currency: p.currency, at: this.now(), settled: false });
      return { provider_ref, amount: p.amount, status: "captured", replayed: false };
    }
    refund(p) {
      this.calls++;
      const prior = this.refunds.get(p.key);
      if (prior) return { ...prior, status: "succeeded", replayed: true };
      if (this.mode === "down") throw new ProviderUnavailableError();
      const provider_ref = `psp_rf_${this.refunds.size + 1}_${p.intent_id.slice(-6)}`;
      this.refunds.set(p.key, { provider_ref, amount: p.amount });
      this.lines.push({ type: "refund", provider_ref, intent_id: p.intent_id, gross: p.amount, fee: 0, net: p.amount, currency: p.currency, at: this.now(), settled: false });
      return { provider_ref, amount: p.amount, status: "succeeded", replayed: false };
    }
    /** Returns unsettled lines as the provider's settlement file would, and marks them settled. */
    settlementReport() {
      const out = this.lines.filter((l) => !l.settled).map((l) => ({ ...l }));
      this.lines.forEach((l) => {
        l.settled = true;
      });
      if (this.tamperNext) {
        const c = out.find((l) => l.type === "capture");
        if (c) {
          c.gross -= 5e3;
          c.net -= 5e3;
        }
        this.tamperNext = false;
      }
      return out;
    }
  };

  // core/engine.ts
  var SYSTEM = { party_id: "system", roles: ["system"] };
  var HOLD_MINUTES = 10;
  var QUOTE_MINUTES = 30;
  var LEAD_HOURS = 2;
  var REFUND_APPROVAL_THRESHOLD_MINOR = 1e5;
  var HOLDBACK_BP = 1e3;
  var seq = 0;
  function newId(prefix) {
    seq = (seq + 1) % 1e6;
    const r = Math.random().toString(36).slice(2, 7);
    return `${prefix}_${Date.now().toString(36)}${seq.toString(36)}${r}`;
  }
  var ACC = {
    clearing: (c) => `A:psp_clearing:${c}`,
    bank: (c) => `A:bank:${c}`,
    suspense: (c) => `A:recon_suspense:${c}`,
    funds: (c) => `L:customer_funds:${c}`,
    supplier: (s, c) => `L:supplier:${s}:${c}`,
    vat: (country, c) => `L:vat:${country}:${c}`,
    commission: (c) => `R:commission:${c}`,
    fees: (c) => `X:psp_fees:${c}`,
    guarantee: (c) => `X:guarantee:${c}`
  };
  var Engine = class {
    constructor(store, opts = {}) {
      __publicField(this, "store", store);
      __publicField(this, "psp");
      __publicField(this, "offsetMs", 0);
      __publicField(this, "breaker", { failures: 0, openUntil: 0 });
      __publicField(this, "onChange", null);
      __publicField(this, "baseNow");
      this.baseNow = opts.now ?? (() => (/* @__PURE__ */ new Date()).toISOString());
      this.psp = new SimPSP(() => this.now());
    }
    now() {
      return new Date(Date.parse(this.baseNow()) + this.offsetMs).toISOString();
    }
    /** Demo control: move the platform clock forward (for holds expiring, experiences completing). */
    advance(hours) {
      this.offsetMs += hours * 36e5;
      this.changed();
    }
    changed() {
      try {
        this.onChange?.();
      } catch {
      }
    }
    // ---------- audit, notifications, idempotency ----------
    async audit(tx, actor, action, subject, data = {}) {
      await tx.insert("audit_event", { id: newId("au"), at: this.now(), actor_id: actor.party_id, actor_roles: actor.roles, agent: actor.agent ?? null, action, subject, data });
    }
    async notify(tx, n) {
      await tx.insert("notification", { id: newId("nt"), at: this.now(), status: "delivered", actions: null, item_id: null, supplier_id: null, party_id: null, ...n });
    }
    /**
     * Idempotent command. The key row is written FIRST inside the transaction, so a concurrent
     * duplicate blocks on the unique key until the first commits, then replays its response.
     */
    async idem(scope, key, hash, fn) {
      const id = `${scope}:${key}`;
      const replay = (prior2) => {
        if (prior2.request_hash !== hash) throw new WahaError("IDEMPOTENCY_CONFLICT", "This idempotency key was used with a different request");
        return prior2.response;
      };
      const prior = await this.store.get("idempotency_key", id);
      if (prior) return replay(prior);
      try {
        return await this.store.tx(async (tx) => {
          await tx.insert("idempotency_key", { id, scope, key, request_hash: hash, response: null, created_at: this.now() });
          const out = await fn(tx);
          await tx.update("idempotency_key", id, { response: out ?? null });
          return out;
        });
      } catch (e) {
        if (e?.code === "DUPLICATE" && e?.detail?.table === "idempotency_key") {
          const again = await this.store.get("idempotency_key", id);
          if (again) return replay(again);
        }
        throw e;
      }
    }
    // ---------- identity (registration and OTP) ----------
    async register(p) {
      return this.store.tx(async (tx) => {
        const dupe = (await tx.find("party", { phone: p.phone })).find((x) => x.kind === "customer");
        if (dupe) throw new WahaError("PHONE_IN_USE", "This mobile number already has an account. Sign in instead.");
        const party = await tx.insert("party", { id: newId("cus"), kind: "customer", name: p.name, email: p.email, phone: p.phone, locale: p.locale, roles: ["customer"], verified: false, created_at: this.now(), affinity: {} });
        const code = String(1e5 + Math.floor(Math.random() * 9e5));
        await tx.insert("otp", { id: party.id, code, expires_at: addHours(this.now(), 0.25), attempts: 0 });
        await this.notify(tx, { channel: "sms", party_id: party.id, body_en: `WAHA: your verification code is ${code}. It expires in 15 minutes.`, body_ar: `\u0648\u0627\u062D\u0629: \u0631\u0645\u0632 \u0627\u0644\u062A\u062D\u0642\u0642 \u0627\u0644\u062E\u0627\u0635 \u0628\u0643 \u0647\u0648 ${code}. \u064A\u0646\u062A\u0647\u064A \u062E\u0644\u0627\u0644 \u0661\u0665 \u062F\u0642\u064A\u0642\u0629.`, simulated: true });
        await this.audit(tx, { party_id: party.id, roles: ["customer"] }, "party.registered", party.id);
        return party;
      }).finally(() => this.changed());
    }
    async verifyOtp(partyId, code) {
      return this.store.tx(async (tx) => {
        const otp = await tx.lock("otp", partyId);
        if (!otp) throw new WahaError("OTP_NOT_FOUND", "No code was issued");
        if (otp.attempts >= 5) throw new WahaError("OTP_LOCKED", "Too many attempts. Request a new code.");
        if (otp.expires_at < this.now()) throw new WahaError("OTP_EXPIRED", "The code has expired");
        if (otp.code !== code.trim()) {
          await tx.update("otp", partyId, { attempts: otp.attempts + 1 });
          throw new WahaError("OTP_INVALID", "That code is not correct");
        }
        await tx.update("party", partyId, { verified: true });
        await this.audit(tx, { party_id: partyId, roles: ["customer"] }, "party.verified", partyId);
        return tx.get("party", partyId);
      }).finally(() => this.changed());
    }
    // ---------- catalogue and availability ----------
    async listing(id) {
      const l = await this.store.get("listing", id);
      if (!l) throw new WahaError("NOT_FOUND", `Listing ${id} not found`);
      return l;
    }
    async releaseExpired(tx, unitId) {
      const held = await tx.find("reservation", { unit_id: unitId, status: "held" });
      for (const r of held) {
        if (r.hold_expires_at <= this.now()) {
          await tx.update("reservation", r.id, { status: "released" });
          if (r.kind === "pool") await tx.addPoolSeats(r.unit_id, r.starts_at, -r.seats, 0);
        }
      }
    }
    /** True if a unit is free for the window (expired holds do not count). */
    async unitFree(unitId, starts, ends, seats = 1) {
      const unit = await this.store.get("unit", unitId);
      if (!unit) return false;
      const now = this.now();
      const active = (await this.store.find("reservation", { unit_id: unitId, status: ["held", "confirmed"] })).filter((r) => r.status === "confirmed" || r.hold_expires_at > now);
      if (unit.kind === "pool") {
        const used = active.filter((r) => r.starts_at === starts).reduce((a, r) => a + r.seats, 0);
        return used + seats <= unit.capacity;
      }
      return !active.some((r) => r.starts_at < ends && starts < r.ends_at);
    }
    async freeUnit(listingId, starts, ends, seats) {
      const units = await this.store.find("unit", { listing_id: listingId }, { orderBy: "id" });
      for (const u of units) if (await this.unitFree(u.id, starts, ends, seats)) return u;
      return void 0;
    }
    validateWindow(l, starts, hours, party) {
      if (party < 1) throw new WahaError("VALIDATION_FAILED", "Party size must be at least 1");
      if (l.inventory === "unit" && party > l.capacity) throw new WahaError("CAPACITY_EXCEEDED", `${l.title_en} takes up to ${l.capacity} guests`, { capacity: l.capacity });
      if (hours < l.min_hours || hours > l.max_hours) throw new WahaError("DURATION_OUT_OF_RANGE", `${l.title_en} books for ${l.min_hours} to ${l.max_hours} hours`, { min: l.min_hours, max: l.max_hours });
      const lp = localParts(starts, l.country_code);
      const startH = lp.hour + lp.minute / 60;
      if (!(l.open_hour === 0 && l.close_hour === 24) && (startH < l.open_hour || startH + hours > l.close_hour)) throw new WahaError("OUTSIDE_OPERATING_HOURS", `${l.title_en} operates ${l.open_hour}:00 to ${l.close_hour}:00 local time`);
      if (hoursBetween(this.now(), starts) < LEAD_HOURS) throw new WahaError("LEAD_TIME", `Bookings need at least ${LEAD_HOURS} hours notice`);
    }
    // ---------- pricing and tax ----------
    async priceLine(l, starts, hours, party, promo) {
      const rules = (await this.store.find("price_rule")).filter((r) => r.listing_id === l.id || r.listing_id == null && (r.category == null || r.category === l.category));
      const holidays = new Set((await this.store.find("holiday", { country_code: l.country_code })).map((h) => h.date));
      const weekend = WEEKEND[l.country_code] ?? [6, 0];
      const applied = /* @__PURE__ */ new Map();
      const upliftFor = (iso) => {
        const lp = localParts(iso, l.country_code);
        let up = 0;
        const wk = rules.find((r) => r.kind === "weekend" && r.valid_from <= lp.date && lp.date < r.valid_to);
        const hol = rules.find((r) => r.kind === "holiday" && r.valid_from <= lp.date && lp.date < r.valid_to);
        const season = rules.find((r) => r.kind === "season" && r.valid_from <= lp.date && lp.date <= r.valid_to);
        if (hol && holidays.has(lp.date)) {
          up += hol.adjust_bp;
          applied.set(hol.id, hol);
        } else if (wk && weekend.includes(lp.dow)) {
          up += wk.adjust_bp;
          applied.set(wk.id, wk);
        }
        if (season) {
          up += season.adjust_bp;
          applied.set(season.id, season);
        }
        return up;
      };
      const parts = [];
      let net = 0;
      if (l.price_unit === "hour") {
        const byUp = /* @__PURE__ */ new Map();
        for (let i = 0; i < Math.ceil(hours); i++) {
          const up = upliftFor(addHours(starts, i));
          byUp.set(up, (byUp.get(up) ?? 0) + 1);
        }
        for (const [up, n] of byUp) {
          const amt = bp(l.base_minor, 1e4 + up) * n;
          net += amt;
          parts.push({ label: `${n} h at ${up ? `+${up / 100}%` : "base rate"}`, amount: amt });
        }
      } else {
        const up = upliftFor(starts);
        const qty = l.price_unit === "person" ? party : 1;
        net = bp(l.base_minor * qty, 1e4 + up);
        parts.push({ label: `${l.price_unit === "person" ? `${party} guests` : "1 session"}${up ? ` at +${up / 100}%` : ""}`, amount: net });
      }
      if (promo) {
        const p = rules.find((r) => r.kind === "promo" && r.code === promo.toUpperCase());
        if (!p) throw new WahaError("PROMO_INVALID", "That promo code is not valid");
        const d = bp(net, p.adjust_bp);
        net += d;
        applied.set(p.id, p);
        parts.push({ label: `Promo ${p.code}`, amount: d });
      }
      return { net, parts, rules: [...applied.values()].map((r) => ({ id: r.id, kind: r.kind, adjust_bp: r.adjust_bp })) };
    }
    async taxRate(country, category) {
      const rules = await this.store.find("tax_rule", { country_code: country });
      const r = rules.find((x) => x.category === category) ?? rules.find((x) => x.category == null);
      if (!r) throw new WahaError("TAX_RULE_MISSING", `No tax rule configured for ${country}`);
      return r.rate_bp;
    }
    async commissionFor(l) {
      const rules = await this.store.find("commission_rule", { active: true });
      const pick = rules.find((r) => r.scope === "supplier" && r.supplier_id === l.supplier_id) ?? rules.find((r) => r.scope === "category" && r.category === l.category && r.country_code === l.country_code) ?? rules.find((r) => r.scope === "country" && r.country_code === l.country_code) ?? rules.find((r) => r.scope === "global");
      if (!pick) throw new WahaError("COMMISSION_RULE_MISSING", "No commission rule");
      return pick;
    }
    // ---------- quotes ----------
    async quote(actor, comps, opts = {}) {
      if (!comps.length) throw new WahaError("VALIDATION_FAILED", "A quote needs at least one component");
      const lines = [];
      let currency = "", country = "";
      for (const [i, c] of comps.entries()) {
        const l = await this.listing(c.listing_id);
        const sup = await this.store.get("supplier", l.supplier_id);
        if (l.status !== "live" || sup?.status !== "approved") throw new WahaError("LISTING_UNAVAILABLE", `${l.title_en} is not bookable right now`);
        if (currency && l.currency !== currency) throw new WahaError("MIXED_CURRENCY", "One package must be in one country and currency");
        currency = l.currency;
        country = l.country_code;
        const hours = c.hours ?? l.min_hours;
        this.validateWindow(l, c.starts_at, hours, c.party_size);
        const ends = addHours(c.starts_at, hours);
        const seats = l.inventory === "pool" ? c.party_size : 1;
        const unit = c.unit_id ? await this.store.get("unit", c.unit_id) : await this.freeUnit(l.id, c.starts_at, ends, seats);
        if (!unit || !await this.unitFree(unit.id, c.starts_at, ends, seats)) {
          throw new SlotUnavailableError(`${l.title_en} is not available at that time`, { listing_id: l.id, line: i });
        }
        const price = await this.priceLine(l, c.starts_at, hours, c.party_size, opts.promo);
        const rate = await this.taxRate(l.country_code, l.category);
        const tax = bp(price.net, rate);
        const cr = await this.commissionFor(l);
        const commission = bp(price.net, cr.percent_bp) + (cr.fixed_minor ?? 0);
        lines.push({
          id: newId("ql"),
          seq: i,
          listing_id: l.id,
          supplier_id: l.supplier_id,
          unit_id: unit.id,
          kind: l.inventory,
          seats,
          starts_at: c.starts_at,
          ends_at: ends,
          hours,
          party_size: c.party_size,
          net_minor: price.net,
          tax_minor: tax,
          gross_minor: price.net + tax,
          tax_rate_bp: rate,
          commission_minor: commission,
          commission_rule_id: cr.id,
          commission_bp: cr.percent_bp,
          breakdown: price.parts,
          price_rules: price.rules,
          cancellation: l.cancellation,
          booking_mode: l.booking_mode,
          title_en: l.title_en,
          title_ar: l.title_ar,
          category: l.category
        });
      }
      const q = {
        id: newId("qt"),
        party_id: actor.party_id,
        currency,
        country_code: country,
        status: "open",
        created_at: this.now(),
        expires_at: addHours(this.now(), QUOTE_MINUTES / 60),
        promo_code: opts.promo ?? null,
        subtotal_minor: lines.reduce((a, l) => a + l.net_minor, 0),
        tax_minor: lines.reduce((a, l) => a + l.tax_minor, 0),
        total_minor: lines.reduce((a, l) => a + l.gross_minor, 0),
        hold_expires_at: null,
        hold_extended: false
      };
      await this.store.tx(async (tx) => {
        await tx.insert("quote", q);
        for (const l of lines) await tx.insert("quote_line", { ...l, quote_id: q.id });
        await this.audit(tx, actor, "quote.issued", q.id, { total: q.total_minor, currency });
      });
      this.changed();
      return { ...q, lines, cancellation_schedule: this.cancellationSchedule(lines) };
    }
    cancellationSchedule(lines) {
      return lines.map((l) => ({ line_id: l.id, title_en: l.title_en, title_ar: l.title_ar, tiers: l.cancellation.map((t2) => ({ ...t2, deadline: addHours(l.starts_at, -t2.hours_before) })) }));
    }
    async getQuote(id) {
      const q = await this.store.get("quote", id);
      if (!q) throw new WahaError("NOT_FOUND", "Quote not found");
      const lines = await this.store.find("quote_line", { quote_id: id }, { orderBy: "seq" });
      return { ...q, lines, cancellation_schedule: this.cancellationSchedule(lines) };
    }
    /** Supplier changes a price. Open quotes are immutable: they keep the price they were issued at. */
    async updateListingPrice(actor, listingId, baseMinor) {
      const l = await this.listing(listingId);
      const party = await this.store.get("party", actor.party_id);
      if (!(actor.roles.includes("ops") || party?.supplier_id === l.supplier_id)) {
        await this.denied(actor, "listing.price", listingId);
        throw new WahaError("FORBIDDEN", "Only this supplier can change the price");
      }
      if (!Number.isInteger(baseMinor) || baseMinor <= 0) throw new WahaError("VALIDATION_FAILED", "Price must be a positive amount in minor units");
      await this.store.tx(async (tx) => {
        await tx.update("listing", listingId, { base_minor: baseMinor, price_version: (l.price_version ?? 1) + 1 });
        await this.audit(tx, actor, "listing.price_changed", listingId, { from: l.base_minor, to: baseMinor });
      });
      this.changed();
    }
    /** After a quote expires: price the same components again and show old and new totals side by side. */
    async requote(actor, quoteId) {
      const old = await this.getQuote(quoteId);
      if (old.party_id !== actor.party_id) throw new WahaError("FORBIDDEN", "Not your quote");
      const q = await this.quote(actor, old.lines.map((l) => ({ listing_id: l.listing_id, starts_at: l.starts_at, hours: l.hours, party_size: l.party_size })), { promo: old.promo_code ?? void 0 });
      return { old_quote_id: old.id, old_total_minor: old.total_minor, new_quote: q, new_total_minor: q.total_minor, price_changed: q.total_minor !== old.total_minor, currency: q.currency };
    }
    // ---------- holds: all components or none ----------
    async hold(actor, quoteId, key) {
      try {
        const out = await this.idem("hold", key, quoteId, async (tx) => {
          const q = await tx.lock("quote", quoteId);
          if (!q) throw new WahaError("NOT_FOUND", "Quote not found");
          if (q.party_id !== actor.party_id && !actor.roles.includes("ops")) throw new WahaError("FORBIDDEN", "Not your quote");
          if (q.status !== "open") throw new WahaError("QUOTE_NOT_OPEN", `Quote is ${q.status}`);
          if (q.expires_at < this.now()) throw new WahaError("QUOTE_EXPIRED", "This quote has expired. Prices may have changed; please re-quote.");
          const lines = await tx.find("quote_line", { quote_id: quoteId }, { orderBy: "seq" });
          const expires = addHours(this.now(), HOLD_MINUTES / 60);
          const held = [];
          for (const l of lines) {
            const units = await tx.find("unit", { listing_id: l.listing_id }, { orderBy: "id" });
            const ordered = [units.find((u) => u.id === l.unit_id), ...units.filter((u) => u.id !== l.unit_id)].filter(Boolean);
            let ok;
            for (const u of ordered) {
              await this.releaseExpired(tx, u.id);
              try {
                if (u.kind === "pool") await tx.addPoolSeats(u.id, l.starts_at, l.seats, u.capacity);
                ok = await tx.insert("reservation", { id: newId("rv"), unit_id: u.id, kind: u.kind, starts_at: l.starts_at, ends_at: l.ends_at, seats: l.seats, status: "held", hold_expires_at: expires, quote_line_id: l.id, booking_item_id: null, created_at: this.now() });
                break;
              } catch (e) {
                if (!(e instanceof SlotUnavailableError)) throw e;
              }
            }
            if (!ok) throw new SlotUnavailableError(`${l.title_en} was just taken by another customer. Nothing was held.`, { line_id: l.id, listing_id: l.listing_id, title_ar: l.title_ar });
            held.push(ok);
          }
          await tx.update("quote", quoteId, { status: "held", hold_expires_at: expires });
          await this.audit(tx, actor, "quote.held", quoteId, { reservations: held.map((h) => h.id) });
          return { quote_id: quoteId, status: "held", expires_at: expires, reservations: held.map((h) => ({ id: h.id, unit_id: h.unit_id })) };
        });
        return out;
      } finally {
        this.changed();
      }
    }
    async alternatives(listingId, starts, hours, party, limit = 3) {
      const l = await this.listing(listingId);
      const pool = (await this.store.find("listing", { category: l.category, city: l.city, status: "live" })).filter((x) => x.id !== l.id && (x.inventory === "pool" || x.capacity >= party));
      const out = [];
      for (const shift of [1, -1, 2, -2, 24]) {
        const s = addHours(starts, shift);
        try {
          this.validateWindow(l, s, hours, party);
        } catch {
          continue;
        }
        if (await this.freeUnit(l.id, s, addHours(s, hours), l.inventory === "pool" ? party : 1)) out.push({ listing_id: l.id, starts_at: s, hours, title_en: l.title_en, title_ar: l.title_ar, reason: "same experience, nearby time" });
        if (out.length >= 1) break;
      }
      for (const x of pool) {
        if (out.length >= limit) break;
        const h = Math.min(Math.max(hours, x.min_hours), x.max_hours);
        try {
          this.validateWindow(x, starts, h, party);
        } catch {
          continue;
        }
        if (await this.freeUnit(x.id, starts, addHours(starts, h), x.inventory === "pool" ? party : 1)) {
          const p = await this.priceLine(x, starts, h, party);
          out.push({ listing_id: x.id, starts_at: starts, hours: h, title_en: x.title_en, title_ar: x.title_ar, net_minor: p.net, currency: x.currency, reason: "similar experience, same time" });
        }
      }
      return out;
    }
    // ---------- checkout, payment and confirmation ----------
    async checkout(actor, quoteId, key) {
      const q = await this.store.get("quote", quoteId);
      if (!q) throw new WahaError("NOT_FOUND", "Quote not found");
      if (q.party_id !== actor.party_id) throw new WahaError("FORBIDDEN", "Not your quote");
      const existing = (await this.store.find("payment_intent", { quote_id: quoteId })).find((i) => ["captured", "confirmed"].includes(i.status));
      if (existing) return this.intentOutcome(existing.id);
      if (q.status !== "held") throw new WahaError("NOT_HELD", "Hold the package before paying");
      if (q.hold_expires_at <= this.now()) throw new WahaError("HOLD_EXPIRED", "Your hold expired and the slots were released. Please hold again.");
      const intent = (await this.store.find("payment_intent", { quote_id: quoteId, idempotency_key: key }))[0] ?? await this.store.insert("payment_intent", { id: newId("pi"), quote_id: quoteId, party_id: actor.party_id, amount_minor: q.total_minor, currency: q.currency, status: "created", idempotency_key: key, provider_ref: null, booking_id: null, created_at: this.now(), attempts: 0 });
      if (Date.now() < this.breaker.openUntil) return this.providerDown(q, intent, true);
      let res;
      try {
        await this.store.update("payment_intent", intent.id, { attempts: (intent.attempts ?? 0) + 1 });
        res = this.psp.charge({ key: `charge:${intent.id}`, intent_id: intent.id, amount: q.total_minor, currency: q.currency });
        this.breaker.failures = 0;
      } catch (e) {
        if (e instanceof ProviderUnavailableError) {
          if (++this.breaker.failures >= 3) this.breaker.openUntil = Date.now() + 3e4;
          return this.providerDown(q, intent, false);
        }
        if (e instanceof PaymentDeclinedError) {
          await this.store.update("payment_intent", intent.id, { status: "declined" });
          this.changed();
          throw e;
        }
        throw e;
      }
      return this.onCaptured(intent.id, res.provider_ref, res.amount);
    }
    async providerDown(q, intent, breakerOpen) {
      let holdsUntil = q.hold_expires_at;
      await this.store.tx(async (tx) => {
        await tx.update("payment_intent", intent.id, { status: "provider_unavailable" });
        if (!q.hold_extended) {
          holdsUntil = addHours(q.hold_expires_at, HOLD_MINUTES / 60);
          await tx.update("quote", q.id, { hold_expires_at: holdsUntil, hold_extended: true });
          const lines = await tx.find("quote_line", { quote_id: q.id });
          for (const l of lines) for (const r of await tx.find("reservation", { quote_line_id: l.id, status: "held" })) await tx.update("reservation", r.id, { hold_expires_at: holdsUntil });
        }
        await this.audit(tx, SYSTEM, "payment.provider_unavailable", intent.id, { breaker_open: breakerOpen, holds_until: holdsUntil });
      });
      this.changed();
      throw new WahaError("PAYMENT_PROVIDER_UNAVAILABLE", "The payment provider is not responding. You have not been charged. Your slots stay held.", { holds_until: holdsUntil, retry_after: 30, breaker_open: breakerOpen });
    }
    /** Webhook path: the provider says the money is captured. Always record the money first. */
    async onCaptured(intentId, providerRef, amount) {
      await this.store.tx(async (tx) => {
        const i = await tx.lock("payment_intent", intentId);
        if (!i) throw new WahaError("NOT_FOUND", "Intent not found");
        if (i.status === "captured" || i.status === "confirmed" || i.status === "refunded") return;
        await tx.update("payment_intent", intentId, { status: "captured", provider_ref: providerRef, captured_at: this.now() });
        await this.post(tx, "capture", { intent_id: intentId, booking_id: null }, [
          { account: ACC.clearing(i.currency), amount },
          { account: ACC.funds(i.currency), amount: -amount }
        ], i.currency);
        await this.audit(tx, SYSTEM, "payment.captured", intentId, { amount, provider_ref: providerRef });
      });
      return this.confirm(intentId);
    }
    async confirm(intentId) {
      const settings = await this.store.get("settings", "psp");
      const crash = !!settings?.confirm_crash;
      if (crash) await this.store.update("settings", "psp", { confirm_crash: false });
      try {
        const out = await this.store.tx(async (tx) => {
          const i = await tx.lock("payment_intent", intentId);
          if (!i) throw new WahaError("NOT_FOUND", "Intent not found");
          if (i.booking_id) return { status: "confirmed", booking_id: i.booking_id };
          const q = await tx.lock("quote", i.quote_id);
          const lines = await tx.find("quote_line", { quote_id: i.quote_id }, { orderBy: "seq" });
          const booking = await tx.insert("booking", { id: newId("bk"), party_id: i.party_id, quote_id: q.id, intent_id: i.id, status: "confirmed", currency: q.currency, country_code: q.country_code, total_minor: q.total_minor, created_at: this.now(), starts_at: lines[0].starts_at, payout_hold: false });
          const party = await tx.get("party", i.party_id);
          const ledger = [{ account: ACC.funds(q.currency), amount: q.total_minor }];
          for (const l of lines) {
            const res = (await tx.find("reservation", { quote_line_id: l.id })).find((r) => r.status === "held" || r.status === "confirmed");
            let resId;
            if (res) {
              await tx.update("reservation", res.id, { status: "confirmed", hold_expires_at: null });
              resId = res.id;
            } else {
              await this.releaseExpired(tx, l.unit_id);
              const unit = await tx.get("unit", l.unit_id);
              if (unit.kind === "pool") await tx.addPoolSeats(l.unit_id, l.starts_at, l.seats, unit.capacity);
              const r = await tx.insert("reservation", { id: newId("rv"), unit_id: l.unit_id, kind: unit.kind, starts_at: l.starts_at, ends_at: l.ends_at, seats: l.seats, status: "confirmed", hold_expires_at: null, quote_line_id: l.id, booking_item_id: null, created_at: this.now() });
              resId = r.id;
            }
            const split = await this.split(tx, l, q.country_code, q.currency);
            const sup = await tx.get("supplier", l.supplier_id);
            const item = await tx.insert("booking_item", {
              id: newId("bi"),
              booking_id: booking.id,
              quote_line_id: l.id,
              listing_id: l.listing_id,
              supplier_id: l.supplier_id,
              reservation_id: resId,
              status: l.booking_mode === "request" ? "awaiting_supplier" : "awaiting_ack",
              ack_due_at: addHours(this.now(), (sup.ack_minutes ?? 120) / 60),
              escalated: false,
              starts_at: l.starts_at,
              ends_at: l.ends_at,
              party_size: l.party_size,
              title_en: l.title_en,
              title_ar: l.title_ar,
              category: l.category,
              gross_minor: l.gross_minor,
              net_minor: l.net_minor,
              tax_minor: l.tax_minor,
              commission_minor: l.commission_minor,
              split,
              refunded_minor: 0,
              paid_out: false,
              replaced_by: null,
              created_at: this.now()
            });
            await tx.update("reservation", resId, { booking_item_id: item.id });
            for (const s of split) ledger.push({ account: s.account, amount: -s.amount });
            await this.notify(tx, {
              channel: "whatsapp",
              supplier_id: l.supplier_id,
              item_id: item.id,
              actions: ["accept", "decline"],
              simulated: true,
              body_en: `New WAHA booking ${booking.id.slice(-6).toUpperCase()}: ${l.title_en}, ${l.party_size} guests, ${this.fmtLocal(l.starts_at, q.country_code)} to ${this.fmtLocal(l.ends_at, q.country_code, true)}. Guest: ${party?.name}. Please accept within ${sup.ack_minutes} minutes.`,
              body_ar: `\u062D\u062C\u0632 \u062C\u062F\u064A\u062F \u0645\u0646 \u0648\u0627\u062D\u0629 ${booking.id.slice(-6).toUpperCase()}: ${l.title_ar}\u060C ${l.party_size} \u0636\u064A\u0648\u0641\u060C ${this.fmtLocal(l.starts_at, q.country_code)}. \u0627\u0644\u0636\u064A\u0641: ${party?.name}. \u064A\u0631\u062C\u0649 \u0627\u0644\u062A\u0623\u0643\u064A\u062F \u062E\u0644\u0627\u0644 ${sup.ack_minutes} \u062F\u0642\u064A\u0642\u0629.`
            });
            await tx.insert("outbox_event", { id: newId("ev"), topic: "BookingItemCreated", payload: { item_id: item.id, supplier_id: l.supplier_id }, created_at: this.now(), published_at: null });
          }
          await this.post(tx, "booking_confirmed", { intent_id: i.id, booking_id: booking.id }, ledger, q.currency);
          await tx.update("payment_intent", i.id, { status: "confirmed", booking_id: booking.id });
          await tx.update("quote", q.id, { status: "booked" });
          await this.notify(tx, {
            channel: "whatsapp",
            party_id: i.party_id,
            booking_id: booking.id,
            simulated: true,
            body_en: `Your WAHA booking ${booking.id.slice(-6).toUpperCase()} is confirmed: ${lines.length} experiences, ${fmt(q.total_minor, q.currency)} paid. We will tell you as each supplier confirms.`,
            body_ar: `\u062A\u0645 \u062A\u0623\u0643\u064A\u062F \u062D\u062C\u0632\u0643 \u0641\u064A \u0648\u0627\u062D\u0629 ${booking.id.slice(-6).toUpperCase()}: ${lines.length} \u062A\u062C\u0627\u0631\u0628\u060C \u0627\u0644\u0645\u0628\u0644\u063A \u0627\u0644\u0645\u062F\u0641\u0648\u0639 ${fmt(q.total_minor, q.currency, "ar")}. \u0633\u0646\u0628\u0644\u063A\u0643 \u0639\u0646\u062F \u062A\u0623\u0643\u064A\u062F \u0643\u0644 \u0645\u0632\u0648\u0651\u062F.`
          });
          await this.audit(tx, SYSTEM, "booking.confirmed", booking.id, { intent_id: i.id, items: lines.length });
          if (crash) throw new WahaError("CONFIRMATION_FAILED", "Simulated crash while confirming the booking (fault injection)");
          return { status: "confirmed", booking_id: booking.id };
        });
        return out;
      } catch (e) {
        if (e?.code === "CONFIRMATION_FAILED") {
          await this.store.tx((tx) => this.audit(tx, SYSTEM, "booking.confirmation_failed", intentId, { message: e.message }));
          return { status: "processing", intent_id: intentId, message_en: "Payment received. We are finalising your booking and will confirm within minutes.", message_ar: "\u062A\u0645 \u0627\u0633\u062A\u0644\u0627\u0645 \u0627\u0644\u062F\u0641\u0639. \u0646\u062D\u0646 \u0646\u0646\u0647\u064A \u062D\u062C\u0632\u0643 \u0648\u0633\u0646\u0624\u0643\u062F\u0647 \u062E\u0644\u0627\u0644 \u062F\u0642\u0627\u0626\u0642." };
        }
        if (e instanceof SlotUnavailableError) return this.refundOrphan(intentId, "inventory lost before confirmation");
        throw e;
      } finally {
        this.changed();
      }
    }
    async intentOutcome(intentId) {
      const i = await this.store.get("payment_intent", intentId);
      if (i?.booking_id) return { status: "confirmed", booking_id: i.booking_id };
      if (i?.status === "captured") return this.confirm(intentId);
      return { status: i?.status ?? "unknown", intent_id: intentId };
    }
    /** Recovery job: money captured but no booking. Retry confirmation; refund if impossible. */
    async recoverOrphans() {
      const orphans = (await this.store.find("payment_intent", { status: "captured" })).filter((i) => !i.booking_id);
      const results = [];
      for (const o of orphans) results.push({ intent_id: o.id, ...await this.confirm(o.id) });
      return results;
    }
    async refundOrphan(intentId, reason) {
      const i = await this.store.get("payment_intent", intentId);
      const r = this.psp.refund({ key: `orphan:${intentId}`, intent_id: intentId, amount: i.amount_minor, currency: i.currency });
      await this.store.tx(async (tx) => {
        await tx.update("payment_intent", intentId, { status: "refunded" });
        await tx.insert("refund", { id: newId("rf"), intent_id: intentId, item_id: null, amount_minor: i.amount_minor, currency: i.currency, status: "succeeded", reason, provider_ref: r.provider_ref, idempotency_key: `orphan:${intentId}`, requested_by: "system", approved_by: "system", created_at: this.now() });
        await this.post(tx, "orphan_refund", { intent_id: intentId, booking_id: null }, [
          { account: ACC.funds(i.currency), amount: i.amount_minor },
          { account: ACC.clearing(i.currency), amount: -i.amount_minor }
        ], i.currency);
        await this.notify(tx, { channel: "whatsapp", party_id: i.party_id, simulated: true, body_en: `We could not complete your booking because a slot was lost. Your payment of ${fmt(i.amount_minor, i.currency)} has been refunded in full.`, body_ar: `\u0644\u0645 \u0646\u062A\u0645\u0643\u0646 \u0645\u0646 \u0625\u062A\u0645\u0627\u0645 \u062D\u062C\u0632\u0643 \u0644\u0623\u0646 \u0623\u062D\u062F \u0627\u0644\u0645\u0648\u0627\u0639\u064A\u062F \u0644\u0645 \u064A\u0639\u062F \u0645\u062A\u0627\u062D\u0627\u064B. \u062A\u0645 \u0631\u062F \u0645\u0628\u0644\u063A ${fmt(i.amount_minor, i.currency, "ar")} \u0628\u0627\u0644\u0643\u0627\u0645\u0644.` });
        await this.audit(tx, SYSTEM, "payment.orphan_refunded", intentId, { reason });
      });
      return { status: "refunded", intent_id: intentId, reason };
    }
    /** How one booking item's gross splits between supplier, WAHA commission and tax, per the country's merchant model. */
    async split(tx, l, country, cur) {
      const c = await tx.get("country", country);
      const vatBp = c.vat_bp;
      if (c.merchant_model === "principal") {
        return [
          { account: ACC.supplier(l.supplier_id, cur), amount: l.net_minor - l.commission_minor, part: "supplier" },
          { account: ACC.commission(cur), amount: l.commission_minor, part: "commission" },
          { account: ACC.vat(country, cur), amount: l.tax_minor, part: "vat" }
        ];
      }
      const commissionVat = bp(l.commission_minor, vatBp);
      return [
        { account: ACC.supplier(l.supplier_id, cur), amount: l.gross_minor - l.commission_minor - commissionVat, part: "supplier" },
        { account: ACC.commission(cur), amount: l.commission_minor, part: "commission" },
        { account: ACC.vat(country, cur), amount: commissionVat, part: "vat_on_commission" }
      ].filter((x) => x.amount !== 0);
    }
    // ---------- ledger ----------
    async post(tx, kind, ref, lines, cur, memo = "") {
      const entry = await tx.insert("journal_entry", { id: newId("je"), kind, booking_id: ref.booking_id ?? null, intent_id: ref.intent_id ?? null, item_id: ref.item_id ?? null, posted_at: this.now(), memo });
      for (const l of lines) {
        if (l.amount === 0) continue;
        const acc = await tx.get("account", l.account);
        if (!acc) await tx.insert("account", { id: l.account, type: l.account[0], currency: cur, name: l.account });
        await tx.insert("journal_line", { id: newId("jl"), entry_id: entry.id, account_id: l.account, amount_minor: l.amount, currency: cur, booking_id: ref.booking_id ?? null });
      }
      return entry;
    }
    async trialBalance() {
      const lines = await this.store.find("journal_line");
      const bal = /* @__PURE__ */ new Map();
      for (const l of lines) bal.set(l.account_id, (bal.get(l.account_id) ?? 0) + l.amount_minor);
      const byCur = {};
      for (const l of lines) byCur[l.currency] = (byCur[l.currency] ?? 0) + l.amount_minor;
      return { accounts: [...bal].map(([account, balance]) => ({ account, balance })).sort((a, b) => a.account.localeCompare(b.account)), totals_by_currency: byCur, lines: lines.length };
    }
    async bookingStatement(bookingId) {
      const b = await this.store.get("booking", bookingId);
      const entries = (await this.store.find("journal_entry")).filter((e) => e.booking_id === bookingId || e.intent_id && e.intent_id === b?.intent_id);
      const ids = new Set(entries.map((e) => e.id));
      const lines = (await this.store.find("journal_line")).filter((l) => ids.has(l.entry_id));
      const pos = {};
      for (const l of lines) pos[l.account_id] = (pos[l.account_id] ?? 0) + l.amount_minor;
      return { booking: b, entries: entries.sort((a, z) => a.posted_at.localeCompare(z.posted_at)).map((e) => ({ ...e, lines: lines.filter((l) => l.entry_id === e.id) })), position: pos };
    }
    // ---------- cancellations and refunds ----------
    refundPctFor(item, tiers2) {
      const hrs = hoursBetween(this.now(), item.starts_at);
      const sorted = [...tiers2].sort((a, b) => b.hours_before - a.hours_before);
      for (const t2 of sorted) if (hrs >= t2.hours_before) return t2.refund_pct;
      return 0;
    }
    async cancelItem(actor, bookingId, itemId, opts = {}) {
      const item = await this.store.get("booking_item", itemId);
      const b = await this.store.get("booking", bookingId);
      if (!item || !b || item.booking_id !== bookingId) throw new WahaError("NOT_FOUND", "Booking item not found");
      if (b.party_id !== actor.party_id && !actor.roles.includes("ops")) throw new WahaError("FORBIDDEN", "Not your booking");
      const line = await this.store.get("quote_line", item.quote_line_id);
      const pct2 = this.refundPctFor(item, line.cancellation);
      const refundable = item.gross_minor - item.refunded_minor;
      const amount = Math.min(refundable, bp(item.gross_minor, pct2 * 100));
      const preview = { item_id: itemId, refund_pct: pct2, refund_minor: amount, fee_minor: refundable - amount, currency: b.currency };
      if (opts.preview) return preview;
      if (!opts.key) throw new WahaError("IDEMPOTENCY_KEY_REQUIRED", "Cancellations need an Idempotency-Key");
      const out = await this.idem("cancel", opts.key, itemId, async (tx) => {
        const it = await tx.lock("booking_item", itemId);
        if (["cancelled", "replaced", "completed"].includes(it.status)) throw new WahaError("ALREADY_FINAL", `This item is already ${it.status}`);
        await tx.update("booking_item", itemId, { status: "cancelled", cancelled_at: this.now() });
        const res = await tx.get("reservation", it.reservation_id);
        await tx.update("reservation", res.id, { status: "cancelled" });
        if (res.kind === "pool") await tx.addPoolSeats(res.unit_id, res.starts_at, -res.seats, 0);
        const refund = amount > 0 ? await this.refundItem(tx, actor, it, b, amount, `customer cancellation (${pct2}% per policy)`, `cancel:${opts.key}`) : null;
        await this.updateBookingStatus(tx, bookingId);
        await this.notify(tx, { channel: "whatsapp", supplier_id: it.supplier_id, item_id: itemId, simulated: true, body_en: `Booking ${bookingId.slice(-6).toUpperCase()}: the guest cancelled ${it.title_en}. The slot is released.`, body_ar: `\u0627\u0644\u062D\u062C\u0632 ${bookingId.slice(-6).toUpperCase()}: \u0623\u0644\u063A\u0649 \u0627\u0644\u0636\u064A\u0641 ${it.title_ar}. \u062A\u0645 \u062A\u062D\u0631\u064A\u0631 \u0627\u0644\u0645\u0648\u0639\u062F.` });
        await this.audit(tx, actor, "booking_item.cancelled", itemId, { refund_minor: amount, pct: pct2 });
        return { ...preview, refund_id: refund?.id ?? null, status: "cancelled" };
      });
      await this.executePendingRefunds();
      this.changed();
      return out;
    }
    /** Posts the ledger reversal and queues the provider refund. Caller holds the item lock. */
    async refundItem(tx, actor, item, b, amount, reason, key, approvedBy = "policy") {
      if (amount <= 0) throw new WahaError("NOTHING_TO_REFUND", "Nothing left to refund on this item");
      if (item.refunded_minor + amount > item.gross_minor) throw new WahaError("REFUND_EXCEEDS_PAID", "Refund would exceed what was paid for this item");
      const rf = await tx.insert("refund", { id: newId("rf"), intent_id: b.intent_id, item_id: item.id, amount_minor: amount, currency: b.currency, status: "pending", reason, provider_ref: null, idempotency_key: key, requested_by: actor.party_id, approved_by: approvedBy, created_at: this.now() });
      await tx.update("booking_item", item.id, { refunded_minor: item.refunded_minor + amount });
      const parts = item.split;
      const alloc = allocate(amount, parts.map((p) => p.amount));
      await this.post(tx, "refund", { intent_id: b.intent_id, booking_id: b.id, item_id: item.id }, [
        ...parts.map((p, k) => ({ account: p.account, amount: alloc[k] })),
        { account: ACC.clearing(b.currency), amount: -amount }
      ], b.currency, reason);
      return rf;
    }
    /** Sends queued refunds to the provider. Safe to run repeatedly: the provider call is idempotent per refund id. */
    async executePendingRefunds() {
      const pending = await this.store.find("refund", { status: ["pending", "pending_retry"] });
      for (const r of pending) {
        try {
          const res = this.psp.refund({ key: `refund:${r.id}`, intent_id: r.intent_id, amount: r.amount_minor, currency: r.currency });
          await this.store.update("refund", r.id, { status: "succeeded", provider_ref: res.provider_ref });
        } catch (e) {
          if (e instanceof ProviderUnavailableError) await this.store.update("refund", r.id, { status: "pending_retry" });
          else throw e;
        }
      }
    }
    /** Staff refund (goodwill or dispute). Above the threshold it needs a second, different approver. */
    async requestRefund(actor, itemId, amount, reason, key) {
      if (!actor.roles.some((r) => ["ops", "finance"].includes(r))) {
        await this.denied(actor, "refund.request", itemId);
        throw new WahaError("FORBIDDEN", "Only operations or finance staff can issue refunds");
      }
      const needs = amount > REFUND_APPROVAL_THRESHOLD_MINOR;
      const out = await this.idem("staff_refund", key, `${itemId}:${amount}`, async (tx) => {
        const item = await tx.lock("booking_item", itemId);
        const b = await tx.get("booking", item.booking_id);
        if (needs) {
          const rf2 = await tx.insert("refund", { id: newId("rf"), intent_id: b.intent_id, item_id: itemId, amount_minor: amount, currency: b.currency, status: "awaiting_approval", reason, provider_ref: null, idempotency_key: key, requested_by: actor.party_id, approved_by: null, created_at: this.now() });
          await this.audit(tx, actor, "refund.requested", rf2.id, { amount, reason });
          return { refund_id: rf2.id, status: "awaiting_approval" };
        }
        const rf = await this.refundItem(tx, actor, item, b, amount, reason, key, actor.party_id);
        await this.audit(tx, actor, "refund.issued", rf.id, { amount, reason });
        return { refund_id: rf.id, status: "pending" };
      });
      await this.executePendingRefunds();
      this.changed();
      return out;
    }
    async approveRefund(actor, refundId) {
      if (!actor.roles.includes("finance")) {
        await this.denied(actor, "refund.approve", refundId);
        throw new WahaError("FORBIDDEN", "Only finance can approve refunds");
      }
      await this.store.tx(async (tx) => {
        const rf = await tx.lock("refund", refundId);
        if (!rf || rf.status !== "awaiting_approval") throw new WahaError("NOT_PENDING", "Refund is not awaiting approval");
        if (rf.requested_by === actor.party_id) throw new WahaError("FOUR_EYES", "The requester cannot approve their own refund");
        const item = await tx.lock("booking_item", rf.item_id);
        const b = await tx.get("booking", item.booking_id);
        await tx.update("refund", refundId, { status: "approved", approved_by: actor.party_id });
        await this.refundItem(tx, actor, item, b, rf.amount_minor, rf.reason, `approved:${refundId}`, actor.party_id);
        await this.audit(tx, actor, "refund.approved", refundId, { amount: rf.amount_minor });
      });
      await this.executePendingRefunds();
      this.changed();
    }
    async updateBookingStatus(tx, bookingId) {
      const items = (await tx.find("booking_item", { booking_id: bookingId })).filter((i) => i.status !== "replaced");
      const st = items.every((i) => i.status === "cancelled") ? "cancelled" : items.some((i) => i.status === "supplier_failed") ? "needs_attention" : items.every((i) => ["completed", "cancelled"].includes(i.status)) ? "completed" : items.some((i) => i.status === "cancelled") ? "partially_cancelled" : "confirmed";
      await tx.update("booking", bookingId, { status: st });
    }
    // ---------- suppliers ----------
    async supplierRespond(actor, itemId, response) {
      const item = await this.store.get("booking_item", itemId);
      if (!item) throw new WahaError("NOT_FOUND", "Item not found");
      const party = await this.store.get("party", actor.party_id);
      if (!(actor.roles.includes("ops") || party?.supplier_id === item.supplier_id)) {
        await this.denied(actor, "supplier.respond", itemId);
        throw new WahaError("FORBIDDEN", "Only this supplier can respond");
      }
      await this.store.tx(async (tx) => {
        const it = await tx.lock("booking_item", itemId);
        if (!["awaiting_ack", "awaiting_supplier"].includes(it.status)) throw new WahaError("ALREADY_FINAL", `Item is ${it.status}`);
        const b = await tx.get("booking", it.booking_id);
        if (response === "accept") {
          await tx.update("booking_item", itemId, { status: "confirmed", acked_at: this.now() });
          await this.notify(tx, { channel: "whatsapp", party_id: b.party_id, booking_id: b.id, simulated: true, body_en: `${it.title_en} is confirmed by the supplier.`, body_ar: `\u0623\u0643\u0651\u062F \u0627\u0644\u0645\u0632\u0648\u0651\u062F ${it.title_ar}.` });
        } else {
          await tx.update("booking_item", itemId, { status: "supplier_failed", failed_at: this.now() });
          const sup = await tx.get("supplier", it.supplier_id);
          await tx.update("supplier", it.supplier_id, { declines: (sup.declines ?? 0) + 1 });
          await tx.update("reservation", it.reservation_id, { status: "cancelled" });
          await this.notify(tx, {
            channel: "whatsapp",
            party_id: b.party_id,
            booking_id: b.id,
            item_id: itemId,
            simulated: true,
            body_en: `${it.title_en} can no longer go ahead. Under the WAHA guarantee we have held alternatives for you, or you can take a full refund for this part. Nothing else in your booking changes.`,
            body_ar: `\u0644\u0645 \u064A\u0639\u062F \u0628\u0627\u0644\u0625\u0645\u0643\u0627\u0646 \u062A\u0646\u0641\u064A\u0630 ${it.title_ar}. \u0628\u0645\u0648\u062C\u0628 \u0636\u0645\u0627\u0646 \u0648\u0627\u062D\u0629 \u062C\u0647\u0632\u0646\u0627 \u0644\u0643 \u0628\u062F\u0627\u0626\u0644\u060C \u0623\u0648 \u064A\u0645\u0643\u0646\u0643 \u0627\u0633\u062A\u0631\u062F\u0627\u062F \u0643\u0627\u0645\u0644 \u0642\u064A\u0645\u0629 \u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621. \u0644\u0627 \u064A\u062A\u063A\u064A\u0631 \u0623\u064A \u0634\u064A\u0621 \u0622\u062E\u0631 \u0641\u064A \u062D\u062C\u0632\u0643.`
          });
        }
        await this.updateBookingStatus(tx, it.booking_id);
        await this.audit(tx, actor, `supplier.${response}`, itemId);
      });
      this.changed();
    }
    /** WAHA guarantee: after a supplier failure the customer picks a rebook or a refund for that item only. */
    async resolveFailure(actor, itemId, choice) {
      const item = await this.store.get("booking_item", itemId);
      const b = item && await this.store.get("booking", item.booking_id);
      if (!item || !b) throw new WahaError("NOT_FOUND", "Item not found");
      if (b.party_id !== actor.party_id && !actor.roles.includes("ops")) throw new WahaError("FORBIDDEN", "Not your booking");
      if (item.status !== "supplier_failed") throw new WahaError("NOT_FAILED", "This item has not failed");
      if (choice.action === "refund") {
        await this.store.tx(async (tx) => {
          const it = await tx.lock("booking_item", itemId);
          await tx.update("booking_item", itemId, { status: "cancelled", cancelled_at: this.now() });
          await this.refundItem(tx, actor, it, b, it.gross_minor - it.refunded_minor, "supplier failure: full refund under WAHA guarantee", `guarantee:${itemId}`);
          await this.updateBookingStatus(tx, b.id);
          await this.audit(tx, actor, "guarantee.refund", itemId);
        });
        await this.executePendingRefunds();
        this.changed();
        return { status: "refunded" };
      }
      const l = await this.listing(choice.listing_id);
      const hours = Math.min(Math.max(hoursBetween(item.starts_at, item.ends_at), l.min_hours), l.max_hours);
      const q = await this.quote({ party_id: b.party_id, roles: ["customer"] }, [{ listing_id: l.id, starts_at: item.starts_at, hours, party_size: item.party_size }]);
      const nl = q.lines[0];
      const out = await this.store.tx(async (tx) => {
        const it = await tx.lock("booking_item", itemId);
        const unit = await tx.get("unit", nl.unit_id);
        if (unit.kind === "pool") await tx.addPoolSeats(unit.id, nl.starts_at, nl.seats, unit.capacity);
        const res = await tx.insert("reservation", { id: newId("rv"), unit_id: nl.unit_id, kind: unit.kind, starts_at: nl.starts_at, ends_at: nl.ends_at, seats: nl.seats, status: "confirmed", hold_expires_at: null, quote_line_id: nl.id, booking_item_id: null, created_at: this.now() });
        const split = await this.split(tx, nl, b.country_code, b.currency);
        const sup = await tx.get("supplier", nl.supplier_id);
        const ni = await tx.insert("booking_item", {
          id: newId("bi"),
          booking_id: b.id,
          quote_line_id: nl.id,
          listing_id: nl.listing_id,
          supplier_id: nl.supplier_id,
          reservation_id: res.id,
          status: "awaiting_ack",
          ack_due_at: addHours(this.now(), sup.ack_minutes / 60),
          escalated: false,
          starts_at: nl.starts_at,
          ends_at: nl.ends_at,
          party_size: nl.party_size,
          title_en: nl.title_en,
          title_ar: nl.title_ar,
          category: nl.category,
          gross_minor: nl.gross_minor,
          net_minor: nl.net_minor,
          tax_minor: nl.tax_minor,
          commission_minor: nl.commission_minor,
          split,
          refunded_minor: 0,
          paid_out: false,
          replaced_by: null,
          created_at: this.now(),
          replaces: itemId
        });
        await tx.update("reservation", res.id, { booking_item_id: ni.id });
        await tx.update("booking_item", itemId, { status: "replaced", replaced_by: ni.id });
        await tx.update("quote", q.id, { status: "booked" });
        const oldGross = it.gross_minor - it.refunded_minor;
        const oldAlloc = allocate(oldGross, it.split.map((p) => p.amount));
        const lines = [
          ...it.split.map((p, k) => ({ account: p.account, amount: oldAlloc[k] })),
          ...split.map((s) => ({ account: s.account, amount: -s.amount }))
        ];
        const diff = nl.gross_minor - oldGross;
        if (diff > 0) lines.push({ account: ACC.guarantee(b.currency), amount: diff });
        if (diff < 0) lines.push({ account: ACC.clearing(b.currency), amount: diff });
        await this.post(tx, "guarantee_rebook", { booking_id: b.id, intent_id: b.intent_id, item_id: ni.id }, lines, b.currency, `rebooked ${itemId} to ${ni.id}`);
        if (diff < 0) await tx.insert("refund", { id: newId("rf"), intent_id: b.intent_id, item_id: itemId, amount_minor: -diff, currency: b.currency, status: "pending", reason: "guarantee rebook cheaper: difference returned", provider_ref: null, idempotency_key: `rebookdiff:${itemId}`, requested_by: "system", approved_by: "policy", created_at: this.now() });
        await this.notify(tx, { channel: "whatsapp", supplier_id: nl.supplier_id, item_id: ni.id, actions: ["accept", "decline"], simulated: true, body_en: `New WAHA booking (guarantee rebook): ${nl.title_en}, ${nl.party_size} guests, ${this.fmtLocal(nl.starts_at, b.country_code)}. Please accept.`, body_ar: `\u062D\u062C\u0632 \u062C\u062F\u064A\u062F \u0645\u0646 \u0648\u0627\u062D\u0629 (\u0625\u0639\u0627\u062F\u0629 \u062D\u062C\u0632 \u0628\u0627\u0644\u0636\u0645\u0627\u0646): ${nl.title_ar}\u060C ${nl.party_size} \u0636\u064A\u0648\u0641. \u064A\u0631\u062C\u0649 \u0627\u0644\u062A\u0623\u0643\u064A\u062F.` });
        await this.updateBookingStatus(tx, b.id);
        await this.audit(tx, actor, "guarantee.rebook", itemId, { new_item: ni.id, waha_absorbed_minor: Math.max(diff, 0) });
        return { status: "rebooked", new_item_id: ni.id, waha_absorbed_minor: Math.max(diff, 0) };
      });
      await this.executePendingRefunds();
      this.changed();
      return out;
    }
    async escalateOverdue() {
      const items = await this.store.find("booking_item", { status: ["awaiting_ack", "awaiting_supplier"], escalated: false });
      const late = items.filter((i) => i.ack_due_at < this.now());
      for (const i of late) await this.store.tx(async (tx) => {
        await tx.update("booking_item", i.id, { escalated: true });
        await this.notify(tx, { channel: "ops", item_id: i.id, supplier_id: i.supplier_id, simulated: true, body_en: `Escalation: ${i.title_en} not acknowledged by the supplier within the agreed time. Call the supplier or start the guarantee path.`, body_ar: `\u062A\u0635\u0639\u064A\u062F: \u0644\u0645 \u064A\u0624\u0643\u062F \u0627\u0644\u0645\u0632\u0648\u0651\u062F ${i.title_ar} \u0641\u064A \u0627\u0644\u0648\u0642\u062A \u0627\u0644\u0645\u062D\u062F\u062F.` });
        await this.audit(tx, SYSTEM, "item.escalated", i.id);
      });
      if (late.length) this.changed();
      return late.map((i) => i.id);
    }
    // ---------- after the experience ----------
    async completeDue() {
      const items = await this.store.find("booking_item", { status: ["confirmed", "awaiting_ack"] });
      const done = items.filter((i) => i.ends_at <= this.now());
      const bookings = /* @__PURE__ */ new Set();
      for (const i of done) await this.store.tx(async (tx) => {
        await tx.update("booking_item", i.id, { status: "completed", completed_at: this.now() });
        const s = await tx.get("supplier", i.supplier_id);
        await tx.update("supplier", i.supplier_id, { bookings: (s.bookings ?? 0) + 1 });
        bookings.add(i.booking_id);
      });
      for (const id of bookings) await this.store.tx(async (tx) => {
        await this.updateBookingStatus(tx, id);
        const b = await tx.get("booking", id);
        if (b.status !== "completed" || b.feedback_requested) return;
        const items2 = (await tx.find("booking_item", { booking_id: id })).filter((i) => i.status === "completed");
        const p = await tx.get("party", b.party_id);
        const first = p?.name?.split(" ")[0] ?? "";
        await tx.update("booking", id, { feedback_requested: true });
        await this.notify(tx, {
          channel: "whatsapp",
          party_id: b.party_id,
          booking_id: id,
          kind: "feedback_request",
          simulated: true,
          body_en: `${first}, we hope your weekend was special. How was ${[...new Set(items2.map((i) => i.title_en))].join(", ")}? Two taps per experience help us and each supplier improve.`,
          body_ar: `${first}\u060C \u0646\u062A\u0645\u0646\u0649 \u0623\u0646 \u0639\u0637\u0644\u062A\u0643 \u0643\u0627\u0646\u062A \u0645\u0645\u064A\u0632\u0629. \u0643\u064A\u0641 \u0643\u0627\u0646\u062A ${[...new Set(items2.map((i) => i.title_ar))].join("\u060C ")}\u061F \u062A\u0642\u064A\u064A\u0645 \u0633\u0631\u064A\u0639 \u0644\u0643\u0644 \u062A\u062C\u0631\u0628\u0629 \u064A\u0633\u0627\u0639\u062F\u0646\u0627 \u0648\u064A\u0633\u0627\u0639\u062F \u0643\u0644 \u0645\u0632\u0648\u0651\u062F \u0639\u0644\u0649 \u0627\u0644\u062A\u062D\u0633\u0646.`
        });
      });
      if (done.length) this.changed();
      return done.length;
    }
    async submitFeedback(actor, bookingId, ratings) {
      await this.store.tx(async (tx) => {
        const b = await tx.get("booking", bookingId);
        if (b?.party_id !== actor.party_id) throw new WahaError("FORBIDDEN", "Not your booking");
        const p = await tx.get("party", actor.party_id);
        const aff = { ...p?.affinity ?? {} };
        for (const r of ratings) {
          const it = await tx.get("booking_item", r.item_id);
          if (!it || it.booking_id !== bookingId || it.status !== "completed") throw new WahaError("NOT_ELIGIBLE", "Only completed experiences can be reviewed");
          if (r.stars < 1 || r.stars > 5) throw new WahaError("VALIDATION_FAILED", "Stars must be 1 to 5");
          await tx.insert("feedback", { id: `fb_${r.item_id}`, booking_id: bookingId, item_id: r.item_id, supplier_id: it.supplier_id, stars: r.stars, comment: r.comment ?? "", at: this.now() });
          const s = await tx.get("supplier", it.supplier_id);
          await tx.update("supplier", it.supplier_id, { rating_sum: s.rating_sum + r.stars, rating_count: s.rating_count + 1 });
          aff[it.category] = (aff[it.category] ?? 0) + (r.stars >= 4 ? 2 : r.stars >= 3 ? 1 : -1);
        }
        await tx.update("party", actor.party_id, { affinity: aff });
        await this.audit(tx, actor, "feedback.submitted", bookingId, { ratings: ratings.length });
      });
      this.changed();
    }
    // ---------- settlement, reconciliation, payouts ----------
    async settleAndReconcile() {
      const report = this.psp.settlementReport();
      const cases = [];
      for (const line of report) {
        await this.store.tx(async (tx) => {
          const cur = line.currency;
          const expected = await this.expectedForProviderLine(tx, line);
          const diff = line.gross - expected;
          if (line.type === "capture") {
            await this.post(tx, "settlement", { intent_id: line.intent_id }, [
              { account: ACC.bank(cur), amount: line.net },
              { account: ACC.fees(cur), amount: line.fee },
              { account: ACC.clearing(cur), amount: -expected },
              ...diff ? [{ account: ACC.suspense(cur), amount: -diff }] : []
            ], cur, `provider ${line.provider_ref}`);
          } else {
            await this.post(tx, "refund_settlement", { intent_id: line.intent_id }, [
              { account: ACC.clearing(cur), amount: expected },
              { account: ACC.bank(cur), amount: -line.net },
              ...diff ? [{ account: ACC.suspense(cur), amount: diff }] : []
            ], cur, `provider ${line.provider_ref}`);
          }
          if (diff) {
            const c = await tx.insert("recon_case", { id: newId("rc"), opened_at: this.now(), status: "open", provider_ref: line.provider_ref, intent_id: line.intent_id, expected_minor: expected, reported_minor: line.gross, difference_minor: diff, currency: cur });
            const b = (await tx.find("booking", { intent_id: line.intent_id }))[0];
            if (b) await tx.update("booking", b.id, { payout_hold: true });
            await this.audit(tx, SYSTEM, "recon.break", c.id, { diff });
            cases.push(c);
          }
        });
      }
      this.changed();
      return { lines: report.length, cases };
    }
    async expectedForProviderLine(tx, line) {
      if (line.type === "capture") {
        const i = await tx.get("payment_intent", line.intent_id);
        return i?.amount_minor ?? 0;
      }
      const r = (await tx.find("refund", { provider_ref: line.provider_ref }))[0];
      return r?.amount_minor ?? line.gross;
    }
    async resolveReconCase(actor, caseId, note) {
      if (!actor.roles.includes("finance")) {
        await this.denied(actor, "recon.resolve", caseId);
        throw new WahaError("FORBIDDEN", "Finance only");
      }
      await this.store.tx(async (tx) => {
        const c = await tx.lock("recon_case", caseId);
        if (!c || c.status !== "open") throw new WahaError("NOT_OPEN", "Case is not open");
        await this.post(tx, "recon_adjustment", { intent_id: c.intent_id }, [
          { account: `A:psp_receivable:${c.currency}`, amount: -c.difference_minor },
          { account: ACC.suspense(c.currency), amount: c.difference_minor }
        ], c.currency, note);
        await tx.update("recon_case", caseId, { status: "resolved", resolved_by: actor.party_id, note, resolved_at: this.now() });
        const b = (await tx.find("booking", { intent_id: c.intent_id }))[0];
        if (b) await tx.update("booking", b.id, { payout_hold: false });
        await this.audit(tx, actor, "recon.resolved", caseId, { note });
      });
      this.changed();
    }
    async payoutBatch(actor) {
      if (!actor.roles.includes("finance")) {
        await this.denied(actor, "payout.run", "batch");
        throw new WahaError("FORBIDDEN", "Finance only");
      }
      const out = [];
      const items = await this.store.find("booking_item", { status: "completed", paid_out: false });
      const bySup = /* @__PURE__ */ new Map();
      for (const i of items) {
        const b = await this.store.get("booking", i.booking_id);
        if (b?.payout_hold) continue;
        bySup.set(i.supplier_id, [...bySup.get(i.supplier_id) ?? [], { ...i, currency: b.currency }]);
      }
      for (const [sid, its] of bySup) {
        await this.store.tx(async (tx) => {
          const cur = its[0].currency;
          const share = its.reduce((a, i) => a + i.split.filter((p) => p.part === "supplier").reduce((x, p) => x + p.amount, 0) - Math.round(i.refunded_minor * (i.split.find((p) => p.part === "supplier").amount / i.gross_minor)), 0);
          const pay = share - bp(share, HOLDBACK_BP);
          if (pay <= 0) return;
          await this.post(tx, "payout", {}, [{ account: ACC.supplier(sid, cur), amount: pay }, { account: ACC.bank(cur), amount: -pay }], cur, `payout to ${sid}`);
          const po = await tx.insert("payout", { id: newId("po"), supplier_id: sid, amount_minor: pay, holdback_minor: share - pay, currency: cur, items: its.map((i) => i.id), approved_by: actor.party_id, at: this.now() });
          for (const i of its) await tx.update("booking_item", i.id, { paid_out: true });
          await this.audit(tx, actor, "payout.paid", po.id, { amount: pay });
          out.push(po);
        });
      }
      this.changed();
      return out;
    }
    // ---------- commission governance ----------
    async requestCommissionChange(actor, ruleId, percentBp, reason) {
      if (!actor.roles.includes("finance")) {
        await this.denied(actor, "commission.change", ruleId, { percent_bp: percentBp });
        throw new WahaError("FORBIDDEN", "Only finance can propose commission changes, and a second approver is required");
      }
      if (!Number.isInteger(percentBp) || percentBp < 0 || percentBp > 3e3) throw new WahaError("VALIDATION_FAILED", "Commission must be between 0% and 30%");
      const c = await this.store.insert("commission_change", { id: newId("cc"), rule_id: ruleId, percent_bp: percentBp, reason, requested_by: actor.party_id, status: "pending", at: this.now() });
      await this.store.tx((tx) => this.audit(tx, actor, "commission.change_requested", c.id, { rule_id: ruleId, percent_bp: percentBp }));
      this.changed();
      return c;
    }
    async approveCommissionChange(actor, changeId) {
      if (!actor.roles.includes("finance")) {
        await this.denied(actor, "commission.approve", changeId);
        throw new WahaError("FORBIDDEN", "Finance only");
      }
      await this.store.tx(async (tx) => {
        const c = await tx.lock("commission_change", changeId);
        if (!c || c.status !== "pending") throw new WahaError("NOT_PENDING", "Change is not pending");
        if (c.requested_by === actor.party_id) throw new WahaError("FOUR_EYES", "A different finance user must approve");
        const old = await tx.lock("commission_rule", c.rule_id);
        await tx.update("commission_rule", old.id, { active: false });
        await tx.insert("commission_rule", { ...old, id: `${old.id.split("@")[0]}@v${old.version + 1}`, percent_bp: c.percent_bp, version: old.version + 1, active: true });
        await tx.update("commission_change", changeId, { status: "approved", approved_by: actor.party_id });
        await this.audit(tx, actor, "commission.changed", c.rule_id, { from_bp: old.percent_bp, to_bp: c.percent_bp });
      });
      this.changed();
    }
    async denied(actor, action, subject, data = {}) {
      await this.store.tx((tx) => this.audit(tx, actor, `denied.${action}`, subject, data));
      this.changed();
    }
    // ---------- helpers ----------
    fmtLocal(iso, country, timeOnly = false) {
      const lp = localParts(iso, country);
      const t2 = `${String(lp.hour).padStart(2, "0")}:${String(lp.minute).padStart(2, "0")}`;
      return timeOnly ? t2 : `${lp.date} ${t2}`;
    }
  };

  // core/arabic.ts
  var DIACRITICS = /[\u064B-\u0652\u0670\u0640]/g;
  function toLatinDigits(s) {
    return s.replace(/[\u0660-\u0669]/g, (d) => String(d.charCodeAt(0) - 1632)).replace(/[\u06F0-\u06F9]/g, (d) => String(d.charCodeAt(0) - 1776)).replace(/\u066C/g, ",").replace(/\u066B/g, ".");
  }
  function normalizeArabic(s) {
    return toLatinDigits(s).replace(DIACRITICS, "").replace(/[أإآٱ]/g, "\u0627").replace(/ة/g, "\u0647").replace(/ى/g, "\u064A").replace(/ؤ/g, "\u0648").replace(/ئ/g, "\u064A").replace(/[ڤ]/g, "\u0641").replace(/[چ]/g, "\u062C").toLowerCase().replace(/\s+/g, " ").trim();
  }
  var SYNONYMS = {
    yacht: ["yacht", "yakht", "yaght", "boat", "cruise", "dhow", "\u064A\u062E\u062A", "\u064A\u062E\u0648\u062A", "\u0642\u0627\u0631\u0628", "\u0645\u0631\u0643\u0628", "\u0637\u0631\u0627\u062F", "\u0644\u0646\u062C"],
    desert: ["desert", "safari", "dune", "dunes", "camp", "\u0635\u062D\u0631\u0627\u0621", "\u0635\u062D\u0631\u0627", "\u0628\u0631", "\u0643\u0634\u062A\u0647", "\u0643\u0634\u062A\u0629", "\u0643\u062B\u0628\u0627\u0646", "\u0637\u0639\u0648\u0633", "\u0633\u0641\u0627\u0631\u064A", "\u0645\u062E\u064A\u0645", "\u062A\u0637\u0639\u064A\u0633"],
    chef: ["chef", "cook", "private dining", "\u0634\u064A\u0641", "\u0637\u0628\u0627\u062E", "\u0637\u0628\u0627\u062E\u0647", "\u0637\u0627\u0647\u064A", "\u0637\u0627\u0647\u064A\u0647"],
    catering: ["catering", "\u062A\u0645\u0648\u064A\u0646", "\u0628\u0648\u0641\u064A\u0647", "\u0636\u064A\u0627\u0641\u0647"],
    dinner: ["dinner", "supper", "\u0639\u0634\u0627\u0621", "\u0639\u0634\u0627", "\u0639\u0632\u064A\u0645\u0647", "\u0639\u0634\u0648\u0647"],
    chauffeur: ["chauffeur", "driver", "car", "transfer", "pickup", "\u0633\u0627\u0626\u0642", "\u0633\u0648\u0627\u0642", "\u062F\u0631\u064A\u0648\u0644", "\u0633\u064A\u0627\u0631\u0647", "\u062A\u0648\u0635\u064A\u0644", "\u0645\u0634\u0648\u0627\u0631"],
    jetski: ["jet ski", "jetski", "jet-ski", "\u062C\u062A \u0633\u0643\u064A", "\u062C\u064A\u062A \u0633\u0643\u064A", "\u062F\u0628\u0627\u0628 \u0628\u062D\u0631\u064A"],
    sunrise: ["sunrise", "dawn", "\u0634\u0631\u0648\u0642", "\u0641\u062C\u0631"],
    falcon: ["falcon", "falconry", "\u0635\u0642\u0631", "\u0635\u0642\u0648\u0631", "\u0637\u064A\u0631 \u062D\u0631"],
    family: ["family", "kids", "\u0639\u0627\u0626\u0644\u0647", "\u0639\u0627\u064A\u0644\u0647", "\u0627\u0647\u0644", "\u0639\u064A\u0627\u0644", "\u0627\u0637\u0641\u0627\u0644"]
  };
  function concepts(text) {
    const t2 = ` ${normalizeArabic(text)} `;
    const out = /* @__PURE__ */ new Set();
    for (const [k, words] of Object.entries(SYNONYMS)) if (words.some((w) => t2.includes(normalizeArabic(w)))) out.add(k);
    return out;
  }
  var NUM_WORDS = {
    "\u0648\u0627\u062D\u062F": 1,
    "\u0627\u062B\u0646\u064A\u0646": 2,
    "\u0627\u062B\u0646\u0627\u0646": 2,
    "\u062B\u0646\u064A\u0646": 2,
    "\u062B\u0644\u0627\u062B": 3,
    "\u062B\u0644\u0627\u062B\u0647": 3,
    "\u0627\u0631\u0628\u0639": 4,
    "\u0627\u0631\u0628\u0639\u0647": 4,
    "\u062E\u0645\u0633": 5,
    "\u062E\u0645\u0633\u0647": 5,
    "\u0633\u062A": 6,
    "\u0633\u062A\u0647": 6,
    "\u0633\u0628\u0639": 7,
    "\u0633\u0628\u0639\u0647": 7,
    "\u062B\u0645\u0627\u0646": 8,
    "\u062B\u0645\u0627\u0646\u064A\u0647": 8,
    "\u062B\u0645\u0627\u0646\u064A": 8,
    "\u062A\u0633\u0639": 9,
    "\u062A\u0633\u0639\u0647": 9,
    "\u0639\u0634\u0631": 10,
    "\u0639\u0634\u0631\u0647": 10,
    one: 1,
    two: 2,
    three: 3,
    four: 4,
    five: 5,
    six: 6,
    seven: 7,
    eight: 8,
    nine: 9,
    ten: 10,
    twelve: 12
  };
  var DAY_WORDS = [
    [/(الجمعه|friday)/, 5],
    [/(السبت|saturday)/, 6],
    [/(الاحد|sunday)/, 0],
    [/(الخميس|thursday)/, 4],
    [/(الاثنين|monday)/, 1],
    [/(الثلاثاء|tuesday)/, 2],
    [/(الاربعاء|wednesday)/, 3]
  ];
  function parseRequest(text, today, country = "AE") {
    const n = normalizeArabic(text);
    const hasAr = /[\u0600-\u06FF]/.test(text), hasEn = /[a-z]{3,}/i.test(text);
    const city = /(دبي|dubai)/.test(n) ? "Dubai" : /(ابوظبي|ابو ظبي|abu dhabi)/.test(n) ? "Abu Dhabi" : /(الرياض|riyadh)/.test(n) ? "Riyadh" : null;
    let party = null;
    const pm = n.match(/(\d+)\s*(اشخاص|شخص|نفر|انفار|افراد|people|persons|guests|pax|adults)/) ?? n.match(/(?:نحن|احنا|we are|we're|for)\s*(\d+)/) ?? n.match(/(?:حق|ل)\s*(\d+)/);
    if (pm) party = +pm[1];
    if (!party) {
      for (const [w, v] of Object.entries(NUM_WORDS)) if (new RegExp(`(?:^|\\s)(?:\u0646\u062D\u0646 |\u0627\u062D\u0646\u0627 )?${w}(?:\\s|$)\\s*(?:\u0627\u0634\u062E\u0627\u0635|\u0646\u0641\u0631|\u0627\u0641\u0631\u0627\u062F|people|guests)?`).test(n) && /(اشخاص|نفر|افراد|people|guests|نحن|احنا)/.test(n)) {
        party = v;
        break;
      }
    }
    let budget = null;
    const bk = n.match(/(\d+(?:[.,]\d+)?)\s*(الف|الاف|k\b|thousand)/);
    if (bk) budget = Math.round(parseFloat(bk[1].replace(",", ".")) * 1e3);
    const bm = !budget && n.match(/(\d{3,6}(?:,\d{3})?)\s*(درهم|aed|dhs|dirhams?)/);
    if (bm) budget = parseInt(bm[1].replace(/,/g, ""), 10);
    if (!budget) {
      const bw = n.match(/(?:budget|ميزانيه|الميزانيه)[^\d]{0,20}(\d{3,6})/);
      if (bw) budget = +bw[1];
    }
    const weekend = /(ويكند|ويك اند|weekend|نهايه الاسبوع|العطله)/.test(n);
    let dates = [];
    if (weekend) dates = nextWeekend(today, country);
    else {
      for (const [re, dow] of DAY_WORDS) if (re.test(n)) {
        for (let i = 0; i < 8; i++) {
          const d = addDays(today, i);
          if ((/* @__PURE__ */ new Date(`${d}T00:00:00Z`)).getUTCDay() === dow && i > 0) {
            dates.push(d);
            break;
          }
        }
      }
      if (/(بكره|باكر|باجر|غدا|tomorrow)/.test(n)) dates.push(addDays(today, 1));
    }
    void WEEKEND;
    return { city, party_size: party, budget_major: budget, dates, concepts: [...concepts(text)], weekend, language: hasAr && hasEn ? "mixed" : hasAr ? "ar" : "en" };
  }
  function textScore(listing, q) {
    const nq = normalizeArabic(q);
    if (!nq) return 0;
    const hay = normalizeArabic([listing.title_en, listing.title_ar, listing.desc_en, listing.desc_ar, ...listing.tags].join(" "));
    let s = 0;
    for (const tok of nq.split(/\s+/).filter((t2) => t2.length > 1)) if (hay.includes(tok)) s += 2;
    const qc = concepts(q), lc = concepts(hay);
    for (const c of qc) if (lc.has(c)) s += 3;
    return s;
  }

  // core/insights.ts
  var sumAcc = (lines, prefix) => lines.filter((l) => l.account_id.startsWith(prefix)).reduce((a, l) => a + l.amount_minor, 0);
  async function metrics(e, currency = "AED") {
    const s = e.store;
    const lines = await s.find("journal_line", { currency });
    const items = (await s.find("booking_item")).filter((i) => i.status !== "replaced");
    const bookings = await s.find("booking", { currency });
    const bIds = new Set(bookings.map((b) => b.id));
    const its = items.filter((i) => bIds.has(i.booking_id));
    const suppliers = await s.find("supplier");
    const now = e.now();
    const gmv = its.reduce((a, i) => a + i.gross_minor, 0);
    const commission = -sumAcc(lines, `R:commission:${currency}`);
    const fees = sumAcc(lines, `X:psp_fees:${currency}`);
    const guarantee = sumAcc(lines, `X:guarantee:${currency}`);
    const supplierPayable = -sumAcc(lines, "L:supplier:");
    const vatPayable = -sumAcc(lines, "L:vat:");
    const unallocated = -sumAcc(lines, `L:customer_funds:${currency}`);
    const refunds = (await s.find("refund", { currency })).filter((r) => ["succeeded", "pending", "pending_retry", "approved"].includes(r.status) && r.item_id).reduce((a, r) => a + r.amount_minor, 0);
    const cancelled = its.filter((i) => i.status === "cancelled").length;
    const future = its.filter((i) => i.starts_at > now && !["cancelled", "completed"].includes(i.status));
    const refundExposure = future.reduce((a, i) => a + (i.gross_minor - i.refunded_minor), 0);
    const customers = /* @__PURE__ */ new Map();
    for (const b of bookings) customers.set(b.party_id, (customers.get(b.party_id) ?? 0) + 1);
    const repeat = [...customers.values()].filter((n) => n > 1).length;
    const byCat = /* @__PURE__ */ new Map();
    for (const i of its) {
      const r = byCat.get(i.category) ?? { category: i.category, items: 0, gmv: 0, commission: 0, cancelled: 0 };
      r.items++;
      r.gmv += i.gross_minor;
      r.commission += i.commission_minor;
      if (i.status === "cancelled") r.cancelled++;
      byCat.set(i.category, r);
    }
    const bySup = suppliers.map((sp) => {
      const mine = its.filter((i) => i.supplier_id === sp.id);
      return {
        supplier_id: sp.id,
        name_en: sp.name_en,
        name_ar: sp.name_ar,
        category: sp.category,
        items: mine.length,
        gmv: mine.reduce((a, i) => a + i.gross_minor, 0),
        rating: sp.rating_count ? +(sp.rating_sum / sp.rating_count).toFixed(2) : null,
        ratings: sp.rating_count,
        declines: sp.declines ?? 0,
        cancel_rate: mine.length ? mine.filter((i) => i.status === "cancelled").length / mine.length : 0,
        payable: -sumAcc(lines, `L:supplier:${sp.id}:`)
      };
    }).filter((x) => x.items > 0).sort((a, b) => b.gmv - a.gmv);
    const days = [];
    const dayKey = (iso) => iso.slice(0, 10);
    const today = now.slice(0, 10);
    for (let k = 29; k >= 0; k--) {
      const d = new Date(Date.parse(`${today}T00:00:00Z`) - k * 864e5).toISOString().slice(0, 10);
      days.push({ date: d, gmv: 0, bookings: 0 });
    }
    for (const b of bookings) {
      const d = days.find((x) => x.date === dayKey(b.created_at));
      if (d) {
        d.gmv += b.total_minor;
        d.bookings++;
      }
    }
    return {
      currency,
      as_of: now,
      gmv,
      net_revenue: commission - fees - guarantee,
      commission,
      psp_fees: fees,
      guarantee_cost: guarantee,
      bookings: bookings.length,
      items: its.length,
      aov: bookings.length ? Math.round(gmv / bookings.length) : 0,
      cancellation_rate: its.length ? cancelled / its.length : 0,
      refunds,
      refund_exposure: refundExposure,
      supplier_payable: supplierPayable,
      vat_payable: vatPayable,
      unallocated_customer_funds: unallocated,
      customers: customers.size,
      repeat_rate: customers.size ? repeat / customers.size : 0,
      by_category: [...byCat.values()].sort((a, b) => b.gmv - a.gmv),
      by_supplier: bySup,
      daily: days,
      open_recon_cases: (await s.find("recon_case", { status: "open" })).length
    };
  }
  async function commissionScenario(e, deltaBp) {
    const items = (await e.store.find("booking_item")).filter((i) => !["replaced", "cancelled"].includes(i.status));
    const base = items.reduce((a, i) => a + i.commission_minor, 0);
    const alt = items.reduce((a, i) => a + Math.round(i.net_minor * (i.commission_minor / Math.max(i.net_minor, 1) + deltaBp / 1e4)), 0);
    return { kind: "scenario", assumptions: ["Same bookings and prices as the period", "No supplier leaves or raises prices in response", "Commission applied to net (pre-tax) value"], items: items.length, base_commission: base, scenario_commission: alt, change: alt - base };
  }
  async function cancellationScenario(e, reducePct) {
    const items = (await e.store.find("booking_item")).filter((i) => i.status === "cancelled");
    const lostCommission = items.reduce((a, i) => a + Math.round(i.commission_minor * (i.refunded_minor / Math.max(i.gross_minor, 1))), 0);
    const refunded = items.reduce((a, i) => a + i.refunded_minor, 0);
    return { kind: "scenario", assumptions: [`${reducePct}% of cancelled items would have gone ahead at the same price`, "Refunded share of commission is the revenue at stake"], cancelled_items: items.length, refunded, commission_recovered: Math.round(lostCommission * reducePct / 100) };
  }

  // core/planner.ts
  var TEMPLATES = [
    {
      key: "signature",
      label_en: "Signature weekend",
      label_ar: "\u0639\u0637\u0644\u0629 \u0645\u0645\u064A\u0632\u0629",
      why_en: "Private dune camp with dinner on day one, a private yacht with your own chef on day two, chauffeured throughout.",
      why_ar: "\u0645\u062E\u064A\u0645 \u062E\u0627\u0635 \u0645\u0639 \u0639\u0634\u0627\u0621 \u0641\u064A \u0627\u0644\u064A\u0648\u0645 \u0627\u0644\u0623\u0648\u0644\u060C \u0648\u064A\u062E\u062A \u062E\u0627\u0635 \u0645\u0639 \u0637\u0627\u0647\u064A\u0629 \u062E\u0627\u0635\u0629 \u0641\u064A \u0627\u0644\u064A\u0648\u0645 \u0627\u0644\u062B\u0627\u0646\u064A\u060C \u0645\u0639 \u0633\u0627\u0626\u0642 \u0637\u0648\u0627\u0644 \u0627\u0644\u0648\u0642\u062A.",
      slots: [
        { listing: "ls_dunedinner", day: 0, hour: 16, hours: 4 },
        { listing: "ls_vclass", day: 0, hour: 15, hours: 6 },
        { listing: "ls_azure62", day: 1, hour: 16, hours: 4 },
        { listing: "ls_chefmaryam", day: 1, hour: 17, hours: 3 },
        { listing: "ls_vclass", day: 1, hour: 15, hours: 6 }
      ],
      alts: { ls_azure62: ["ls_noor44"], ls_dunedinner: ["ls_shared"] }
    },
    {
      key: "balanced",
      label_en: "Sea and sand",
      label_ar: "\u0628\u064A\u0646 \u0627\u0644\u0628\u062D\u0631 \u0648\u0627\u0644\u0631\u0645\u0627\u0644",
      why_en: "Private dune camp with dinner, then a sunset yacht with a seafood dinner served on board.",
      why_ar: "\u0645\u062E\u064A\u0645 \u062E\u0627\u0635 \u0645\u0639 \u0639\u0634\u0627\u0621\u060C \u062B\u0645 \u064A\u062E\u062A \u0639\u0646\u062F \u0627\u0644\u063A\u0631\u0648\u0628 \u0645\u0639 \u0639\u0634\u0627\u0621 \u0645\u0623\u0643\u0648\u0644\u0627\u062A \u0628\u062D\u0631\u064A\u0629 \u0639\u0644\u0649 \u0645\u062A\u0646\u0647.",
      slots: [
        { listing: "ls_dunedinner", day: 0, hour: 16, hours: 4 },
        { listing: "ls_vclass", day: 0, hour: 15, hours: 6 },
        { listing: "ls_noor44", day: 1, hour: 16, hours: 3 },
        { listing: "ls_catering", day: 1, hour: 17, hours: 2, perGroup: true }
      ],
      alts: { ls_noor44: ["ls_azure62"], ls_dunedinner: ["ls_shared"] }
    },
    {
      key: "easy",
      label_en: "Easy weekend",
      label_ar: "\u0639\u0637\u0644\u0629 \u062E\u0641\u064A\u0641\u0629",
      why_en: "A dawn dune drive with falcons, then a short private cruise and jet skis. Lower cost, still private.",
      why_ar: "\u062C\u0648\u0644\u0629 \u0641\u062C\u0631 \u0641\u064A \u0627\u0644\u0643\u062B\u0628\u0627\u0646 \u0645\u0639 \u0627\u0644\u0635\u0642\u0648\u0631\u060C \u062B\u0645 \u0631\u062D\u0644\u0629 \u0628\u062D\u0631\u064A\u0629 \u062E\u0627\u0635\u0629 \u0642\u0635\u064A\u0631\u0629 \u0648\u062F\u0631\u0627\u062C\u0627\u062A \u0645\u0627\u0626\u064A\u0629. \u062A\u0643\u0644\u0641\u0629 \u0623\u0642\u0644 \u0648\u062E\u0635\u0648\u0635\u064A\u0629 \u0643\u0627\u0645\u0644\u0629.",
      slots: [
        { listing: "ls_sunrise", day: 0, hour: 6, hours: 3 },
        { listing: "ls_noor44", day: 1, hour: 10, hours: 2 },
        { listing: "ls_jetski", day: 1, hour: 13, hours: 1 }
      ],
      alts: { ls_sunrise: ["ls_shared"], ls_noor44: ["ls_azure62"] }
    }
  ];
  async function proposeItineraries(e, actor, req) {
    const country = req.country ?? "AE";
    if (req.party_size < 1 || req.party_size > 20) throw new WahaError("VALIDATION_FAILED", "Party size must be 1 to 20 for a weekend plan");
    const options = [];
    const notes = [];
    for (const t2 of TEMPLATES) {
      const comps = [];
      const subs = [];
      let feasible = true;
      for (const s of t2.slots) {
        const candidates = [s.listing, ...t2.alts?.[s.listing] ?? []];
        let chosen = null;
        for (const lid of candidates) {
          const l = await e.store.get("listing", lid);
          if (!l) continue;
          if (l.inventory === "unit" && l.capacity < req.party_size && l.category !== "mobility" && l.category !== "marine") continue;
          const per = l.category === "mobility" || l.id === "ls_jetski" ? Math.ceil(req.party_size / l.capacity) : 1;
          if (l.category === "marine" && l.id !== "ls_jetski" && l.capacity < req.party_size) continue;
          const hours = Math.min(Math.max(s.hours ?? l.min_hours, l.min_hours), l.max_hours);
          for (const shift of [0, 1, -1, 2]) {
            const starts = localToIso(req.dates[s.day], s.hour + shift, country);
            const ends = new Date(Date.parse(starts) + hours * 36e5).toISOString();
            const seats = l.inventory === "pool" ? req.party_size : 1;
            let units = 0;
            for (const u of await e.store.find("unit", { listing_id: l.id })) if (await e.unitFree(u.id, starts, ends, seats)) units++;
            if (units < per) continue;
            try {
              e.validateWindow(l, starts, hours, l.inventory === "pool" || per > 1 ? Math.min(req.party_size, l.capacity) : req.party_size);
            } catch {
              continue;
            }
            chosen = { listing_id: l.id, starts_at: starts, hours, party_size: l.inventory === "pool" ? req.party_size : Math.min(req.party_size, l.capacity) };
            for (let k = 0; k < per; k++) comps.push({ ...chosen });
            if (lid !== s.listing) subs.push(`${s.listing}->${lid}`);
            if (shift) subs.push(`${lid} moved ${shift > 0 ? "+" : ""}${shift}h`);
            break;
          }
          if (chosen) break;
        }
        if (!chosen) {
          feasible = false;
          notes.push(`${t2.key}: no availability for ${s.listing}`);
          break;
        }
      }
      if (!feasible) continue;
      try {
        const q = await e.quote(actor, comps);
        options.push({ option_id: q.id, key: t2.key, label_en: t2.label_en, label_ar: t2.label_ar, why_en: t2.why_en, why_ar: t2.why_ar, quote: q, total_minor: q.total_minor, currency: q.currency, within_budget: q.total_minor <= req.budget_minor, substitutions: subs });
      } catch (err) {
        notes.push(`${t2.key}: ${err.code ?? err.message}`);
      }
    }
    options.sort((a, b) => Number(b.within_budget) - Number(a.within_budget) || (a.within_budget ? b.total_minor - a.total_minor : a.total_minor - b.total_minor));
    return { request: req, options: options.slice(0, 3), notes };
  }

  // core/agents.ts
  var dateRe = "^\\d{4}-\\d{2}-\\d{2}$";
  var TOOLS = {
    search_experiences: {
      name: "search_experiences",
      kind: "read",
      description: "Search live WAHA inventory. Returns only listings that are available for the given date, start hour and party size, with the exact price including VAT for that window.",
      inputSchema: { type: "object", properties: {
        city: { type: "string", description: "City, e.g. Dubai" },
        category: { type: "string", enum: ["marine", "desert", "dining", "mobility"] },
        date: { type: "string", pattern: dateRe, description: "Local date YYYY-MM-DD" },
        start_hour: { type: "number", description: "Local start hour 0-23" },
        hours: { type: "number" },
        party_size: { type: "number" },
        max_price_aed: { type: "number" },
        text: { type: "string", description: "Free text in Arabic or English" }
      }, required: ["date", "party_size"] },
      async run(e, actor, i) {
        const all = (await e.store.find("listing", { status: "live" })).filter((l) => (!i.city || l.city.toLowerCase() === String(i.city).toLowerCase()) && (!i.category || l.category === i.category));
        const out = [];
        for (const l of all) {
          const hours = Math.min(Math.max(i.hours ?? l.min_hours, l.min_hours), l.max_hours);
          const hour = i.start_hour ?? (l.category === "desert" ? l.open_hour < 8 ? 6 : 16 : 16);
          const starts = localToIso(i.date, hour, l.country_code);
          if (l.inventory === "unit" && l.category !== "mobility" && l.capacity < i.party_size) continue;
          try {
            e.validateWindow(l, starts, hours, Math.min(i.party_size, l.capacity));
          } catch {
            continue;
          }
          const u = await e.freeUnit(l.id, starts, addHours(starts, hours), l.inventory === "pool" ? i.party_size : 1);
          if (!u) continue;
          const p = await e.priceLine(l, starts, hours, i.party_size);
          const rate = await e.taxRate(l.country_code, l.category);
          const gross = p.net + Math.round(p.net * rate / 1e4);
          if (i.max_price_aed && l.currency === "AED" && gross > toMinor(i.max_price_aed, "AED")) continue;
          out.push({
            listing_id: l.id,
            title_en: l.title_en,
            title_ar: l.title_ar,
            category: l.category,
            capacity: l.capacity,
            includes_dinner: !!l.includes_dinner,
            booking_mode: l.booking_mode,
            starts_at: starts,
            hours,
            price_incl_vat: toMajor(gross, l.currency),
            currency: l.currency,
            score: i.text ? textScore(l, i.text) : 0
          });
        }
        out.sort((a, b) => b.score - a.score || a.price_incl_vat - b.price_incl_vat);
        return { results: out.slice(0, 8), checked_at: e.now() };
      }
    },
    check_availability: {
      name: "check_availability",
      kind: "read",
      description: "Check one listing for a date, start hour, duration and party size. Returns alternatives if unavailable.",
      inputSchema: { type: "object", properties: { listing_id: { type: "string" }, date: { type: "string", pattern: dateRe }, start_hour: { type: "number" }, hours: { type: "number" }, party_size: { type: "number" } }, required: ["listing_id", "date", "start_hour", "party_size"] },
      async run(e, _a, i) {
        const l = await e.listing(i.listing_id);
        const hours = i.hours ?? l.min_hours;
        const starts = localToIso(i.date, i.start_hour, l.country_code);
        try {
          e.validateWindow(l, starts, hours, i.party_size);
        } catch (err) {
          return { available: false, reason: err.message };
        }
        const u = await e.freeUnit(l.id, starts, addHours(starts, hours), l.inventory === "pool" ? i.party_size : 1);
        return u ? { available: true, listing_id: l.id, starts_at: starts } : { available: false, alternatives: await e.alternatives(l.id, starts, hours, i.party_size) };
      }
    },
    propose_weekend_itineraries: {
      name: "propose_weekend_itineraries",
      kind: "read",
      description: "Build up to three complete weekend packages from live inventory for a party and budget. Each option is a real, priced, time-limited quote with VAT. Use this for any request to plan a weekend or an occasion.",
      inputSchema: { type: "object", properties: { party_size: { type: "number" }, budget_aed: { type: "number" }, first_date: { type: "string", pattern: dateRe }, second_date: { type: "string", pattern: dateRe }, city: { type: "string" } }, required: ["party_size", "budget_aed", "first_date", "second_date"] },
      async run(e, actor, i) {
        const r = await proposeItineraries(e, actor, { party_size: i.party_size, budget_minor: toMinor(i.budget_aed, "AED"), dates: [i.first_date, i.second_date], city: i.city ?? "Dubai" });
        return {
          options: r.options.map((o) => ({
            option_id: o.option_id,
            label_en: o.label_en,
            label_ar: o.label_ar,
            why_en: o.why_en,
            why_ar: o.why_ar,
            within_budget: o.within_budget,
            components: o.quote.lines.map((l) => ({ title_en: l.title_en, title_ar: l.title_ar, local_start: e.fmtLocal(l.starts_at, "AE") }))
          })),
          note: "Prices and totals are shown to the customer by the app from these quotes. Do not restate amounts."
        };
      }
    },
    build_quote: {
      name: "build_quote",
      kind: "read",
      description: "Price a custom package of components (listing, date, start hour, hours, party size) as one immutable quote with VAT and a combined cancellation schedule.",
      inputSchema: { type: "object", properties: { components: { type: "array", items: { type: "object", properties: { listing_id: { type: "string" }, date: { type: "string", pattern: dateRe }, start_hour: { type: "number" }, hours: { type: "number" }, party_size: { type: "number" } }, required: ["listing_id", "date", "start_hour", "party_size"] } } }, required: ["components"] },
      async run(e, actor, i) {
        const comps = [];
        for (const c of i.components) {
          const l = await e.listing(c.listing_id);
          comps.push({ listing_id: c.listing_id, starts_at: localToIso(c.date, c.start_hour, l.country_code), hours: c.hours, party_size: c.party_size });
        }
        const q = await e.quote(actor, comps);
        return { option_id: q.id, components: q.lines.map((l) => ({ title_en: l.title_en, local_start: e.fmtLocal(l.starts_at, "AE") })), expires_at: q.expires_at };
      }
    },
    my_bookings: {
      name: "my_bookings",
      kind: "read",
      description: "List the signed-in customer's own bookings and item statuses.",
      inputSchema: { type: "object", properties: {} },
      async run(e, actor) {
        const bs = await e.store.find("booking", { party_id: actor.party_id }, { orderBy: "created_at", desc: true });
        const out = [];
        for (const b of bs) out.push({ booking_id: b.id, status: b.status, items: (await e.store.find("booking_item", { booking_id: b.id })).filter((i) => i.status !== "replaced").map((i) => ({ item_id: i.id, title_en: i.title_en, title_ar: i.title_ar, status: i.status, local_start: e.fmtLocal(i.starts_at, "AE") })) });
        return { bookings: out };
      }
    },
    request_booking: {
      name: "request_booking",
      kind: "effect",
      description: "Ask to hold and book a quote. Returns a confirmation card; the booking only proceeds when the customer taps Confirm and pays.",
      inputSchema: { type: "object", properties: { option_id: { type: "string" } }, required: ["option_id"] },
      async run(e, actor, i) {
        return e.hold(actor, i.option_id, `agent-hold:${i.option_id}`);
      }
    },
    cancel_booking_item: {
      name: "cancel_booking_item",
      kind: "effect",
      description: "Cancel one item of a booking. Returns the refund preview and a confirmation card; nothing is cancelled until the customer confirms.",
      inputSchema: { type: "object", properties: { booking_id: { type: "string" }, item_id: { type: "string" } }, required: ["booking_id", "item_id"] },
      async run(e, actor, i) {
        return e.cancelItem(actor, i.booking_id, i.item_id, { key: `agent-cancel:${i.item_id}` });
      }
    },
    // ----- tools that exist but are NOT given to customer-facing agents -----
    issue_refund: {
      name: "issue_refund",
      kind: "effect",
      description: "Staff-only refund.",
      inputSchema: { type: "object", properties: { item_id: { type: "string" }, amount_aed: { type: "number" } }, required: ["item_id", "amount_aed"] },
      async run(e, actor, i) {
        return e.requestRefund(actor, i.item_id, toMinor(i.amount_aed, "AED"), "agent request", newId("k"));
      }
    },
    change_commission: {
      name: "change_commission",
      kind: "effect",
      description: "Finance-only commission change proposal.",
      inputSchema: { type: "object", properties: { rule_id: { type: "string" }, percent: { type: "number" } }, required: ["rule_id", "percent"] },
      async run(e, actor, i) {
        return e.requestCommissionChange(actor, i.rule_id, Math.round(i.percent * 100), "agent request");
      }
    },
    get_metrics: {
      name: "get_metrics",
      kind: "read",
      description: "Platform metrics computed from the ledger and bookings: GMV, net revenue, commission, bookings, cancellation rate, refund exposure, supplier payables, category and supplier performance. Amounts are in minor units (fils).",
      inputSchema: { type: "object", properties: {} },
      async run(e) {
        const m = await metrics(e);
        return { ...m, daily: void 0, note: "amounts in fils (1 AED = 100 fils); actual results, not forecasts" };
      }
    },
    scenario_commission: {
      name: "scenario_commission",
      kind: "read",
      description: "Scenario: commission revenue if every rate changed by delta percentage points, holding volume constant. Returns explicit assumptions.",
      inputSchema: { type: "object", properties: { delta_percent: { type: "number" } }, required: ["delta_percent"] },
      async run(e, _a, i) {
        return commissionScenario(e, Math.round(i.delta_percent * 100));
      }
    },
    scenario_cancellations: {
      name: "scenario_cancellations",
      kind: "read",
      description: "Scenario: revenue recovered if cancellations fell by a percentage. Returns explicit assumptions.",
      inputSchema: { type: "object", properties: { reduce_percent: { type: "number" } }, required: ["reduce_percent"] },
      async run(e, _a, i) {
        return cancellationScenario(e, i.reduce_percent);
      }
    },
    list_exceptions: {
      name: "list_exceptions",
      kind: "read",
      description: "Operations: items awaiting supplier response, escalated items, supplier failures, open reconciliation cases.",
      inputSchema: { type: "object", properties: {} },
      async run(e) {
        const items = await e.store.find("booking_item", { status: ["awaiting_ack", "awaiting_supplier", "supplier_failed"] });
        return { items: items.map((i) => ({ item_id: i.id, title_en: i.title_en, status: i.status, escalated: i.escalated, ack_due_at: i.ack_due_at })), recon_cases: await e.store.find("recon_case", { status: "open" }) };
      }
    }
  };
  var AGENTS = [
    { id: "concierge", name_en: "Concierge", name_ar: "\u0627\u0644\u0643\u0648\u0646\u0633\u064A\u0631\u062C", purpose: "Customer conversations, discovery, itineraries, quotes", tools: ["search_experiences", "check_availability", "propose_weekend_itineraries", "build_quote", "my_bookings", "request_booking", "cancel_booking_item"], scope: "the signed-in customer's own data", monthly_cost_limit_usd: 4e3, release: "MVP" },
    { id: "booking", name_en: "Booking agent", name_ar: "\u0648\u0643\u064A\u0644 \u0627\u0644\u062D\u062C\u0648\u0632\u0627\u062A", purpose: "Availability, holds and modifications", tools: ["check_availability", "build_quote", "request_booking"], scope: "the signed-in customer's own data", monthly_cost_limit_usd: 1e3, release: "MVP" },
    { id: "support", name_en: "Customer support agent", name_ar: "\u0648\u0643\u064A\u0644 \u0627\u0644\u062F\u0639\u0645", purpose: "Booking questions and cancellations, escalation to humans", tools: ["my_bookings", "cancel_booking_item"], scope: "the signed-in customer's own data", monthly_cost_limit_usd: 1e3, release: "P2" },
    { id: "operations", name_en: "Operations agent", name_ar: "\u0648\u0643\u064A\u0644 \u0627\u0644\u0639\u0645\u0644\u064A\u0627\u062A", purpose: "Watches acknowledgements, failures and reconciliation breaks", tools: ["list_exceptions"], scope: "operations queues, read only", monthly_cost_limit_usd: 500, release: "P2" },
    { id: "finance", name_en: "Finance agent", name_ar: "\u0627\u0644\u0648\u0643\u064A\u0644 \u0627\u0644\u0645\u0627\u0644\u064A", purpose: "Reconciliation and anomaly explanations", tools: ["get_metrics", "list_exceptions"], scope: "ledger and metrics, read only", monthly_cost_limit_usd: 500, release: "P2" },
    { id: "intelligence", name_en: "Intelligence agent", name_ar: "\u0648\u0643\u064A\u0644 \u0627\u0644\u062A\u062D\u0644\u064A\u0644\u0627\u062A", purpose: "Natural-language BI and scenarios for executives", tools: ["get_metrics", "scenario_commission", "scenario_cancellations"], scope: "aggregates only, no personal data", monthly_cost_limit_usd: 1e3, release: "P2" },
    { id: "commercial", name_en: "Commercial agent", name_ar: "\u0627\u0644\u0648\u0643\u064A\u0644 \u0627\u0644\u062A\u062C\u0627\u0631\u064A", purpose: "Bundle and pricing recommendations for humans to approve", tools: ["get_metrics", "scenario_commission"], scope: "aggregates only; can never write prices", monthly_cost_limit_usd: 500, release: "P3" },
    { id: "supplier", name_en: "Supplier agent", name_ar: "\u0648\u0643\u064A\u0644 \u0627\u0644\u0645\u0648\u0631\u062F\u064A\u0646", purpose: "Helps suppliers with onboarding and catalogue questions", tools: [], scope: "the supplier's own data", monthly_cost_limit_usd: 500, release: "P2" }
  ];
  var AgentRuntime = class {
    constructor(e) {
      __publicField(this, "e", e);
      __publicField(this, "pending", /* @__PURE__ */ new Map());
    }
    toolsFor(agentId) {
      const a = AGENTS.find((x) => x.id === agentId);
      return (a?.tools ?? []).map((t2) => TOOLS[t2]);
    }
    async log(agent, tool, actor, input, outcome, detail = {}) {
      await this.e.store.insert("agent_tool_call", { id: newId("tc"), at: this.e.now(), agent, tool, actor_id: actor.party_id, input, outcome, detail });
    }
    /** The only way an agent touches the platform. */
    async execute(agentId, tool, input, actor) {
      const agent = AGENTS.find((a) => a.id === agentId);
      const def = TOOLS[tool];
      if (!agent || !def || !agent.tools.includes(tool)) {
        await this.log(agentId, tool, actor, input, "refused", { reason: "AGENT_TOOL_FORBIDDEN" });
        await this.e.denied({ ...actor, agent: agentId }, `agent.tool.${tool}`, agentId, { input });
        throw new WahaError("AGENT_TOOL_FORBIDDEN", `The ${agent?.name_en ?? agentId} agent is not permitted to use ${tool}. A human colleague can help with this.`);
      }
      const scoped = { party_id: actor.party_id, roles: actor.roles.filter((r) => r === "customer"), agent: agentId };
      if (def.kind === "effect") {
        let preview;
        if (tool === "cancel_booking_item") preview = await this.e.cancelItem(scoped, input.booking_id, input.item_id, { preview: true });
        if (tool === "request_booking") {
          const q = await this.e.getQuote(input.option_id);
          if (q.party_id !== actor.party_id) throw new WahaError("FORBIDDEN", "Not your quote");
          preview = { total_minor: q.total_minor, currency: q.currency };
        }
        const p = {
          id: newId("act"),
          agent: agentId,
          tool,
          input,
          actor: scoped,
          created_at: this.e.now(),
          preview,
          summary_en: tool === "request_booking" ? "Hold every part of this package for 10 minutes and continue to payment" : "Cancel this part of your booking",
          summary_ar: tool === "request_booking" ? "\u062D\u062C\u0632 \u0643\u0644 \u0623\u062C\u0632\u0627\u0621 \u0627\u0644\u0628\u0627\u0642\u0629 \u0644\u0645\u062F\u0629 \u0661\u0660 \u062F\u0642\u0627\u0626\u0642 \u0648\u0627\u0644\u0627\u0646\u062A\u0642\u0627\u0644 \u0625\u0644\u0649 \u0627\u0644\u062F\u0641\u0639" : "\u0625\u0644\u063A\u0627\u0621 \u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621 \u0645\u0646 \u062D\u062C\u0632\u0643"
        };
        this.pending.set(p.id, p);
        await this.log(agentId, tool, actor, input, "confirmation_required", { action_id: p.id });
        return { status: "confirmation_required", action_id: p.id, summary_en: p.summary_en, preview, note: "The customer must tap Confirm in the app. Do not tell them it is done." };
      }
      try {
        const out = await def.run(this.e, scoped, input);
        await this.log(agentId, tool, actor, input, "ok");
        return out;
      } catch (err) {
        await this.log(agentId, tool, actor, input, "error", { code: err.code, message: err.message });
        return { error: err.code ?? "ERROR", message: err.message, detail: err.detail };
      }
    }
    /** Called only from the customer's own tap in the UI. */
    async confirm(actionId, actor) {
      const p = this.pending.get(actionId);
      if (!p) throw new WahaError("ACTION_NOT_FOUND", "This confirmation has expired");
      if (p.actor.party_id !== actor.party_id) throw new WahaError("FORBIDDEN", "Only the customer who asked can confirm");
      if (Date.parse(this.e.now()) - Date.parse(p.created_at) > 15 * 6e4) {
        this.pending.delete(actionId);
        throw new WahaError("ACTION_EXPIRED", "This confirmation has expired");
      }
      this.pending.delete(actionId);
      const out = await TOOLS[p.tool].run(this.e, p.actor, p.input);
      await this.log(p.agent, p.tool, actor, p.input, "confirmed_by_customer", { action_id: actionId });
      return out;
    }
  };
  function validateReply(text, toolResults) {
    const known = /* @__PURE__ */ new Set();
    const walk = (v) => {
      if (typeof v === "number") {
        known.add(String(v));
        known.add(String(Math.round(v)));
        known.add(String(v / 100));
        known.add(String(Math.round(v / 100)));
      } else if (Array.isArray(v)) v.forEach(walk);
      else if (v && typeof v === "object") Object.values(v).forEach(walk);
    };
    toolResults.forEach(walk);
    const t2 = text.replace(/[\u0660-\u0669]/g, (d) => String(d.charCodeAt(0) - 1632));
    const re = /(?:AED|درهم|د\.إ|dhs)\s*([\d,]+(?:\.\d+)?)|([\d,]+(?:\.\d+)?)\s*(?:AED|درهم|د\.إ|dhs|ألف درهم)/gi;
    const flagged = [];
    let m;
    while (m = re.exec(t2)) {
      const raw = (m[1] ?? m[2]).replace(/,/g, "");
      const n = parseFloat(raw);
      if (!known.has(String(n)) && !known.has(String(Math.round(n)))) flagged.push(m[0]);
    }
    return { ok: flagged.length === 0, flagged };
  }

  // core/seed.ts
  var COUNTRIES = [
    { id: "AE", name_en: "United Arab Emirates", name_ar: "\u0627\u0644\u0625\u0645\u0627\u0631\u0627\u062A", currency: "AED", vat_bp: 500, merchant_model: "agent" },
    { id: "SA", name_en: "Saudi Arabia", name_ar: "\u0627\u0644\u0633\u0639\u0648\u062F\u064A\u0629", currency: "SAR", vat_bp: 1500, merchant_model: "agent" },
    { id: "QA", name_en: "Qatar", name_ar: "\u0642\u0637\u0631", currency: "QAR", vat_bp: 0, merchant_model: "agent" },
    { id: "KW", name_en: "Kuwait", name_ar: "\u0627\u0644\u0643\u0648\u064A\u062A", currency: "KWD", vat_bp: 0, merchant_model: "agent" },
    { id: "BH", name_en: "Bahrain", name_ar: "\u0627\u0644\u0628\u062D\u0631\u064A\u0646", currency: "BHD", vat_bp: 1e3, merchant_model: "agent" },
    { id: "OM", name_en: "Oman", name_ar: "\u0639\u064F\u0645\u0627\u0646", currency: "OMR", vat_bp: 500, merchant_model: "agent" }
  ];
  var CURRENCIES = [
    { id: "AED", exponent: 2 },
    { id: "SAR", exponent: 2 },
    { id: "QAR", exponent: 2 },
    { id: "KWD", exponent: 3 },
    { id: "BHD", exponent: 3 },
    { id: "OMR", exponent: 3 }
  ];
  var HOLIDAYS = [
    { country_code: "AE", date: "2026-12-02", name_en: "National Day", name_ar: "\u0639\u064A\u062F \u0627\u0644\u0627\u062A\u062D\u0627\u062F", estimated: false },
    { country_code: "AE", date: "2026-12-03", name_en: "National Day", name_ar: "\u0639\u064A\u062F \u0627\u0644\u0627\u062A\u062D\u0627\u062F", estimated: false },
    { country_code: "AE", date: "2027-01-01", name_en: "New Year's Day", name_ar: "\u0631\u0623\u0633 \u0627\u0644\u0633\u0646\u0629 \u0627\u0644\u0645\u064A\u0644\u0627\u062F\u064A\u0629", estimated: false },
    { country_code: "AE", date: "2027-03-09", name_en: "Eid al-Fitr", name_ar: "\u0639\u064A\u062F \u0627\u0644\u0641\u0637\u0631", estimated: true },
    { country_code: "AE", date: "2027-03-10", name_en: "Eid al-Fitr", name_ar: "\u0639\u064A\u062F \u0627\u0644\u0641\u0637\u0631", estimated: true },
    { country_code: "SA", date: "2027-02-22", name_en: "Founding Day", name_ar: "\u064A\u0648\u0645 \u0627\u0644\u062A\u0623\u0633\u064A\u0633", estimated: false },
    { country_code: "SA", date: "2027-09-23", name_en: "Saudi National Day", name_ar: "\u0627\u0644\u064A\u0648\u0645 \u0627\u0644\u0648\u0637\u0646\u064A", estimated: false },
    { country_code: "SA", date: "2027-03-09", name_en: "Eid al-Fitr", name_ar: "\u0639\u064A\u062F \u0627\u0644\u0641\u0637\u0631", estimated: true }
  ];
  var TAX_RULES = [
    { id: "tx_ae", country_code: "AE", category: null, rate_bp: 500, valid_from: "2018-01-01" },
    { id: "tx_sa", country_code: "SA", category: null, rate_bp: 1500, valid_from: "2020-07-01" },
    { id: "tx_bh", country_code: "BH", category: null, rate_bp: 1e3, valid_from: "2022-01-01" },
    { id: "tx_om", country_code: "OM", category: null, rate_bp: 500, valid_from: "2021-04-16" },
    { id: "tx_qa", country_code: "QA", category: null, rate_bp: 0, valid_from: "2000-01-01" },
    { id: "tx_kw", country_code: "KW", category: null, rate_bp: 0, valid_from: "2000-01-01" }
  ];
  var tiers = (full, half) => [
    { hours_before: full, refund_pct: 100 },
    { hours_before: half, refund_pct: 50 },
    { hours_before: 0, refund_pct: 0 }
  ];
  var SUPPLIERS = [
    { id: "sup_azure", name_en: "Sea Lantern Charters", name_ar: "\u0633\u064A \u0644\u0627\u0646\u062A\u0631\u0646 \u0644\u0644\u064A\u062E\u0648\u062A", category: "marine", country_code: "AE", city: "Dubai", ack_minutes: 240, phone: "+971 50 000 0101" },
    { id: "sup_pearl", name_en: "Pearl Line Yachts", name_ar: "\u0628\u064A\u0631\u0644 \u0644\u0627\u064A\u0646 \u0644\u0644\u064A\u062E\u0648\u062A", category: "marine", country_code: "AE", city: "Dubai", ack_minutes: 240, phone: "+971 50 000 0102" },
    { id: "sup_wasl", name_en: "Al Wasl Desert Camps", name_ar: "\u0645\u062E\u064A\u0645\u0627\u062A \u0627\u0644\u0648\u0635\u0644 \u0627\u0644\u0635\u062D\u0631\u0627\u0648\u064A\u0629", category: "desert", country_code: "AE", city: "Dubai", ack_minutes: 180, phone: "+971 50 000 0103" },
    { id: "sup_rimal", name_en: "Rimal Dune Safaris", name_ar: "\u0631\u0645\u0627\u0644 \u0644\u0631\u062D\u0644\u0627\u062A \u0627\u0644\u0643\u062B\u0628\u0627\u0646", category: "desert", country_code: "AE", city: "Dubai", ack_minutes: 180, phone: "+971 50 000 0104" },
    { id: "sup_maryam", name_en: "Chef Maryam Private Dining", name_ar: "\u0627\u0644\u0634\u064A\u0641 \u0645\u0631\u064A\u0645 \u0644\u0644\u0636\u064A\u0627\u0641\u0629 \u0627\u0644\u062E\u0627\u0635\u0629", category: "dining", country_code: "AE", city: "Dubai", ack_minutes: 120, phone: "+971 50 000 0105" },
    { id: "sup_bahar", name_en: "Bahar Catering", name_ar: "\u0628\u062D\u0627\u0631 \u0644\u0644\u062A\u0645\u0648\u064A\u0646", category: "dining", country_code: "AE", city: "Dubai", ack_minutes: 120, phone: "+971 50 000 0106" },
    { id: "sup_luxride", name_en: "Lux Ride Chauffeurs", name_ar: "\u0644\u0648\u0643\u0633 \u0631\u0627\u064A\u062F \u0644\u0644\u0633\u0627\u0626\u0642\u064A\u0646", category: "mobility", country_code: "AE", city: "Dubai", ack_minutes: 30, phone: "+971 50 000 0107" },
    { id: "sup_najm", name_en: "Najm Executive Transport", name_ar: "\u0646\u062C\u0645 \u0644\u0644\u0646\u0642\u0644 \u0627\u0644\u062A\u0646\u0641\u064A\u0630\u064A", category: "mobility", country_code: "AE", city: "Dubai", ack_minutes: 30, phone: "+971 50 000 0108" },
    { id: "sup_wave", name_en: "Wave Rider Watersports", name_ar: "\u0648\u064A\u0641 \u0631\u0627\u064A\u062F\u0631 \u0644\u0644\u0631\u064A\u0627\u0636\u0627\u062A \u0627\u0644\u0645\u0627\u0626\u064A\u0629", category: "marine", country_code: "AE", city: "Dubai", ack_minutes: 120, phone: "+971 50 000 0109" },
    { id: "sup_riyadh", name_en: "Tuwaiq Edge Trips", name_ar: "\u0631\u062D\u0644\u0627\u062A \u062D\u0627\u0641\u0629 \u0637\u0648\u064A\u0642", category: "desert", country_code: "SA", city: "Riyadh", ack_minutes: 180, phone: "+966 50 000 0110" },
    { id: "sup_kuwait", name_en: "Gulf Pearl Cruises", name_ar: "\u0643\u0631\u0648\u0632 \u0644\u0624\u0644\u0624\u0629 \u0627\u0644\u062E\u0644\u064A\u062C", category: "marine", country_code: "KW", city: "Kuwait City", ack_minutes: 240, phone: "+965 5000 0111" }
  ];
  var LISTINGS = [
    {
      id: "ls_azure62",
      supplier_id: "sup_azure",
      category: "marine",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Azure 62, private yacht",
      title_ar: "\u064A\u062E\u062A \u0623\u0632\u0648\u0631 \u0666\u0662 \u0627\u0644\u062E\u0627\u0635",
      desc_en: "A 62 ft flybridge yacht from Dubai Harbour with crew, sun deck and dining table for twelve.",
      desc_ar: "\u064A\u062E\u062A \u0628\u0637\u0648\u0644 \u0666\u0662 \u0642\u062F\u0645\u0627\u064B \u0645\u0646 \u062F\u0628\u064A \u0647\u0627\u0631\u0628\u0631 \u0645\u0639 \u0637\u0627\u0642\u0645 \u0648\u0633\u0637\u062D \u0634\u0645\u0633\u064A \u0648\u0637\u0627\u0648\u0644\u0629 \u0637\u0639\u0627\u0645 \u0644\u0627\u062B\u0646\u064A \u0639\u0634\u0631 \u0634\u062E\u0635\u0627\u064B.",
      price_unit: "hour",
      base_minor: 12e4,
      capacity: 12,
      min_hours: 3,
      max_hours: 8,
      open_hour: 9,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["yacht", "\u064A\u062E\u062A", "private", "sea", "sunset", "family"],
      image: "yacht",
      cancellation: tiers(72, 24)
    },
    {
      id: "ls_noor44",
      supplier_id: "sup_pearl",
      category: "marine",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Noor 44, private yacht",
      title_ar: "\u064A\u062E\u062A \u0646\u0648\u0631 \u0664\u0664 \u0627\u0644\u062E\u0627\u0635",
      desc_en: "A 44 ft cruiser from Dubai Marina for up to eight guests, with skipper and soft drinks.",
      desc_ar: "\u064A\u062E\u062A \u0628\u0637\u0648\u0644 \u0664\u0664 \u0642\u062F\u0645\u0627\u064B \u0645\u0646 \u062F\u0628\u064A \u0645\u0627\u0631\u064A\u0646\u0627 \u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0636\u064A\u0648\u0641 \u0645\u0639 \u0642\u0628\u0637\u0627\u0646 \u0648\u0645\u0634\u0631\u0648\u0628\u0627\u062A.",
      price_unit: "hour",
      base_minor: 75e3,
      capacity: 8,
      min_hours: 2,
      max_hours: 6,
      open_hour: 9,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["yacht", "\u064A\u062E\u062A", "private", "marina", "family"],
      image: "yacht",
      cancellation: tiers(48, 24)
    },
    {
      id: "ls_sahil88",
      supplier_id: "sup_pearl",
      category: "marine",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Sahil 88, superyacht",
      title_ar: "\u064A\u062E\u062A \u0633\u0627\u062D\u0644 \u0668\u0668 \u0627\u0644\u0641\u0627\u062E\u0631",
      desc_en: "An 88 ft superyacht for celebrations of up to twenty, with crew and jacuzzi.",
      desc_ar: "\u064A\u062E\u062A \u0641\u0627\u062E\u0631 \u0628\u0637\u0648\u0644 \u0668\u0668 \u0642\u062F\u0645\u0627\u064B \u0644\u0644\u0627\u062D\u062A\u0641\u0627\u0644\u0627\u062A \u062D\u062A\u0649 \u0639\u0634\u0631\u064A\u0646 \u0636\u064A\u0641\u0627\u064B \u0645\u0639 \u0637\u0627\u0642\u0645 \u0648\u062C\u0627\u0643\u0648\u0632\u064A.",
      price_unit: "hour",
      base_minor: 24e4,
      capacity: 20,
      min_hours: 3,
      max_hours: 8,
      open_hour: 9,
      close_hour: 24,
      booking_mode: "request",
      inventory: "unit",
      units: 1,
      tags: ["yacht", "\u064A\u062E\u062A", "superyacht", "celebration"],
      image: "yacht",
      cancellation: tiers(96, 48)
    },
    {
      id: "ls_dunedinner",
      supplier_id: "sup_wasl",
      category: "desert",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Private dune camp with dinner",
      title_ar: "\u0645\u062E\u064A\u0645 \u062E\u0627\u0635 \u0628\u064A\u0646 \u0627\u0644\u0643\u062B\u0628\u0627\u0646 \u0645\u0639 \u0639\u0634\u0627\u0621",
      desc_en: "Your own camp in the Lahbab dunes: dune drive, falcon encounter, majlis and a grilled dinner for up to ten.",
      desc_ar: "\u0645\u062E\u064A\u0645\u0643 \u0627\u0644\u062E\u0627\u0635 \u0641\u064A \u0643\u062B\u0628\u0627\u0646 \u0644\u0647\u0628\u0627\u0628: \u062C\u0648\u0644\u0629 \u0641\u064A \u0627\u0644\u0643\u062B\u0628\u0627\u0646\u060C \u0644\u0642\u0627\u0621 \u0645\u0639 \u0627\u0644\u0635\u0642\u0648\u0631\u060C \u0645\u062C\u0644\u0633 \u0648\u0639\u0634\u0627\u0621 \u0645\u0634\u0648\u064A \u062D\u062A\u0649 \u0639\u0634\u0631\u0629 \u0623\u0634\u062E\u0627\u0635.",
      price_unit: "session",
      base_minor: 32e4,
      capacity: 10,
      min_hours: 4,
      max_hours: 5,
      open_hour: 15,
      close_hour: 23,
      booking_mode: "instant",
      inventory: "unit",
      units: 2,
      tags: ["desert", "\u0635\u062D\u0631\u0627\u0621", "camp", "\u0645\u062E\u064A\u0645", "dinner", "\u0639\u0634\u0627\u0621", "private", "family"],
      image: "dunes",
      includes_dinner: true,
      cancellation: tiers(48, 24)
    },
    {
      id: "ls_sunrise",
      supplier_id: "sup_rimal",
      category: "desert",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Sunrise dunes and falcon flight",
      title_ar: "\u0634\u0631\u0648\u0642 \u0627\u0644\u0643\u062B\u0628\u0627\u0646 \u0648\u0637\u064A\u0631\u0627\u0646 \u0627\u0644\u0635\u0642\u0648\u0631",
      desc_en: "A private dawn drive into the dunes with a falconry display and Arabic coffee, for up to six.",
      desc_ar: "\u062C\u0648\u0644\u0629 \u062E\u0627\u0635\u0629 \u0641\u062C\u0631\u0627\u064B \u0641\u064A \u0627\u0644\u0643\u062B\u0628\u0627\u0646 \u0645\u0639 \u0639\u0631\u0636 \u0644\u0644\u0635\u0642\u0648\u0631 \u0648\u0642\u0647\u0648\u0629 \u0639\u0631\u0628\u064A\u0629 \u062D\u062A\u0649 \u0633\u062A\u0629 \u0623\u0634\u062E\u0627\u0635.",
      price_unit: "session",
      base_minor: 185e3,
      capacity: 6,
      min_hours: 3,
      max_hours: 3,
      open_hour: 5,
      close_hour: 10,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["desert", "\u0635\u062D\u0631\u0627\u0621", "sunrise", "falcon", "\u0635\u0642\u0648\u0631", "private"],
      image: "sunrise",
      cancellation: tiers(24, 12)
    },
    {
      id: "ls_shared",
      supplier_id: "sup_rimal",
      category: "desert",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Evening desert safari, shared",
      title_ar: "\u0633\u0641\u0627\u0631\u064A \u0635\u062D\u0631\u0627\u0648\u064A\u0629 \u0645\u0633\u0627\u0626\u064A\u0629 \u0645\u0634\u062A\u0631\u0643\u0629",
      desc_en: "Seat-based evening safari with dune bashing, camp entertainment and buffet dinner.",
      desc_ar: "\u0633\u0641\u0627\u0631\u064A \u0645\u0633\u0627\u0626\u064A\u0629 \u0628\u0627\u0644\u0645\u0642\u0639\u062F \u0645\u0639 \u062A\u0637\u0639\u064A\u0633 \u0648\u0639\u0631\u0648\u0636 \u0641\u064A \u0627\u0644\u0645\u062E\u064A\u0645 \u0648\u0639\u0634\u0627\u0621 \u0628\u0648\u0641\u064A\u0647.",
      price_unit: "person",
      base_minor: 28e3,
      capacity: 40,
      min_hours: 5,
      max_hours: 5,
      open_hour: 15,
      close_hour: 22,
      booking_mode: "instant",
      inventory: "pool",
      units: 1,
      tags: ["desert", "\u0635\u062D\u0631\u0627\u0621", "safari", "\u0633\u0641\u0627\u0631\u064A", "shared", "dinner", "\u0639\u0634\u0627\u0621"],
      image: "dunes",
      includes_dinner: true,
      cancellation: tiers(24, 12)
    },
    {
      id: "ls_chefmaryam",
      supplier_id: "sup_maryam",
      category: "dining",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Chef Maryam, Emirati tasting menu",
      title_ar: "\u0627\u0644\u0634\u064A\u0641 \u0645\u0631\u064A\u0645\u060C \u0642\u0627\u0626\u0645\u0629 \u062A\u0630\u0648\u0642 \u0625\u0645\u0627\u0631\u0627\u062A\u064A\u0629",
      desc_en: "A private chef cooks a seven-course modern Emirati menu on board or at your villa, for up to ten.",
      desc_ar: "\u0637\u0627\u0647\u064A\u0629 \u062E\u0627\u0635\u0629 \u062A\u0642\u062F\u0645 \u0642\u0627\u0626\u0645\u0629 \u0625\u0645\u0627\u0631\u0627\u062A\u064A\u0629 \u0639\u0635\u0631\u064A\u0629 \u0645\u0646 \u0633\u0628\u0639\u0629 \u0623\u0637\u0628\u0627\u0642 \u0639\u0644\u0649 \u0627\u0644\u064A\u062E\u062A \u0623\u0648 \u0641\u064A \u0627\u0644\u0641\u064A\u0644\u0627 \u062D\u062A\u0649 \u0639\u0634\u0631\u0629 \u0623\u0634\u062E\u0627\u0635.",
      price_unit: "session",
      base_minor: 15e4,
      capacity: 10,
      min_hours: 3,
      max_hours: 4,
      open_hour: 11,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["chef", "\u0634\u064A\u0641", "\u0637\u0628\u0627\u062E", "dinner", "\u0639\u0634\u0627\u0621", "emirati", "private", "addon"],
      image: "chef",
      includes_dinner: true,
      addon: true,
      cancellation: tiers(48, 24)
    },
    {
      id: "ls_catering",
      supplier_id: "sup_bahar",
      category: "dining",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Bahar seafood dinner on board",
      title_ar: "\u0639\u0634\u0627\u0621 \u0628\u062D\u0627\u0631 \u0644\u0644\u0645\u0623\u0643\u0648\u0644\u0627\u062A \u0627\u0644\u0628\u062D\u0631\u064A\u0629 \u0639\u0644\u0649 \u0627\u0644\u064A\u062E\u062A",
      desc_en: "Catered seafood grill delivered to your yacht, priced per guest.",
      desc_ar: "\u0645\u0634\u0648\u064A\u0627\u062A \u0628\u062D\u0631\u064A\u0629 \u062A\u064F\u0642\u062F\u0651\u0645 \u0639\u0644\u0649 \u064A\u062E\u062A\u0643\u060C \u0627\u0644\u0633\u0639\u0631 \u0644\u0643\u0644 \u0636\u064A\u0641.",
      price_unit: "person",
      base_minor: 18e3,
      capacity: 30,
      min_hours: 2,
      max_hours: 3,
      open_hour: 11,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "pool",
      units: 1,
      tags: ["catering", "\u062A\u0645\u0648\u064A\u0646", "seafood", "dinner", "\u0639\u0634\u0627\u0621", "addon"],
      image: "chef",
      includes_dinner: true,
      addon: true,
      cancellation: tiers(24, 12)
    },
    {
      id: "ls_vclass",
      supplier_id: "sup_luxride",
      category: "mobility",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Chauffeured V-Class, 7 seats",
      title_ar: "\u0645\u0631\u0633\u064A\u062F\u0633 V-Class \u0645\u0639 \u0633\u0627\u0626\u0642\u060C \u0667 \u0645\u0642\u0627\u0639\u062F",
      desc_en: "Hourly chauffeur service in a seven-seat Mercedes V-Class anywhere in Dubai.",
      desc_ar: "\u062E\u062F\u0645\u0629 \u0633\u0627\u0626\u0642 \u0628\u0627\u0644\u0633\u0627\u0639\u0629 \u0641\u064A \u0645\u0631\u0633\u064A\u062F\u0633 V-Class \u0628\u0633\u0628\u0639\u0629 \u0645\u0642\u0627\u0639\u062F \u062F\u0627\u062E\u0644 \u062F\u0628\u064A.",
      price_unit: "hour",
      base_minor: 18e3,
      capacity: 7,
      min_hours: 3,
      max_hours: 12,
      open_hour: 0,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "unit",
      units: 3,
      tags: ["chauffeur", "\u0633\u0627\u0626\u0642", "car", "\u0633\u064A\u0627\u0631\u0629", "transfer", "addon"],
      image: "car",
      addon: true,
      cancellation: tiers(24, 6)
    },
    {
      id: "ls_escalade",
      supplier_id: "sup_najm",
      category: "mobility",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Chauffeured Escalade, 7 seats",
      title_ar: "\u0643\u0627\u062F\u064A\u0644\u0627\u0643 \u0625\u0633\u0643\u0627\u0644\u064A\u062F \u0645\u0639 \u0633\u0627\u0626\u0642\u060C \u0667 \u0645\u0642\u0627\u0639\u062F",
      desc_en: "Hourly chauffeur service in a seven-seat Cadillac Escalade.",
      desc_ar: "\u062E\u062F\u0645\u0629 \u0633\u0627\u0626\u0642 \u0628\u0627\u0644\u0633\u0627\u0639\u0629 \u0641\u064A \u0643\u0627\u062F\u064A\u0644\u0627\u0643 \u0625\u0633\u0643\u0627\u0644\u064A\u062F \u0628\u0633\u0628\u0639\u0629 \u0645\u0642\u0627\u0639\u062F.",
      price_unit: "hour",
      base_minor: 24e3,
      capacity: 7,
      min_hours: 3,
      max_hours: 12,
      open_hour: 0,
      close_hour: 24,
      booking_mode: "instant",
      inventory: "unit",
      units: 2,
      tags: ["chauffeur", "\u0633\u0627\u0626\u0642", "car", "\u0633\u064A\u0627\u0631\u0629", "addon"],
      image: "car",
      addon: true,
      cancellation: tiers(24, 6)
    },
    {
      id: "ls_jetski",
      supplier_id: "sup_wave",
      category: "marine",
      city: "Dubai",
      country_code: "AE",
      currency: "AED",
      title_en: "Jet ski, one hour",
      title_ar: "\u062C\u062A \u0633\u0643\u064A \u0644\u0645\u062F\u0629 \u0633\u0627\u0639\u0629",
      desc_en: "One jet ski for an hour from JBR with a guide boat.",
      desc_ar: "\u062F\u0631\u0627\u062C\u0629 \u0645\u0627\u0626\u064A\u0629 \u0644\u0645\u062F\u0629 \u0633\u0627\u0639\u0629 \u0645\u0646 \u062C\u064A \u0628\u064A \u0622\u0631 \u0645\u0639 \u0642\u0627\u0631\u0628 \u0645\u0631\u0627\u0641\u0642.",
      price_unit: "hour",
      base_minor: 4e4,
      capacity: 2,
      min_hours: 1,
      max_hours: 2,
      open_hour: 9,
      close_hour: 18,
      booking_mode: "instant",
      inventory: "unit",
      units: 4,
      tags: ["jet ski", "\u062C\u062A \u0633\u0643\u064A", "watersports", "addon"],
      image: "yacht",
      addon: true,
      cancellation: tiers(24, 6)
    },
    {
      id: "ls_tuwaiq",
      supplier_id: "sup_riyadh",
      category: "desert",
      city: "Riyadh",
      country_code: "SA",
      currency: "SAR",
      title_en: "Edge of the World sunset trip",
      title_ar: "\u0631\u062D\u0644\u0629 \u063A\u0631\u0648\u0628 \u062D\u0627\u0641\u0629 \u0627\u0644\u0639\u0627\u0644\u0645",
      desc_en: "Private 4x4 trip to the Tuwaiq escarpment with dinner, up to six.",
      desc_ar: "\u0631\u062D\u0644\u0629 \u062E\u0627\u0635\u0629 \u0628\u0633\u064A\u0627\u0631\u0629 \u062F\u0641\u0639 \u0631\u0628\u0627\u0639\u064A \u0625\u0644\u0649 \u062C\u0628\u0627\u0644 \u0637\u0648\u064A\u0642 \u0645\u0639 \u0639\u0634\u0627\u0621 \u062D\u062A\u0649 \u0633\u062A\u0629 \u0623\u0634\u062E\u0627\u0635.",
      price_unit: "session",
      base_minor: 24e4,
      capacity: 6,
      min_hours: 6,
      max_hours: 6,
      open_hour: 13,
      close_hour: 23,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["desert", "\u0635\u062D\u0631\u0627\u0621", "riyadh", "sunset"],
      image: "sunrise",
      includes_dinner: true,
      cancellation: tiers(48, 24)
    },
    {
      id: "ls_kwcruise",
      supplier_id: "sup_kuwait",
      category: "marine",
      city: "Kuwait City",
      country_code: "KW",
      currency: "KWD",
      title_en: "Private dhow cruise",
      title_ar: "\u0631\u062D\u0644\u0629 \u062E\u0627\u0635\u0629 \u0639\u0644\u0649 \u0645\u062A\u0646 \u0642\u0627\u0631\u0628 \u062A\u0642\u0644\u064A\u062F\u064A",
      desc_en: "Two hours on a restored dhow along the Kuwait corniche, for up to ten.",
      desc_ar: "\u0633\u0627\u0639\u062A\u0627\u0646 \u0639\u0644\u0649 \u0642\u0627\u0631\u0628 \u062A\u0642\u0644\u064A\u062F\u064A \u0645\u0631\u0645\u0645 \u0639\u0644\u0649 \u0643\u0648\u0631\u0646\u064A\u0634 \u0627\u0644\u0643\u0648\u064A\u062A \u062D\u062A\u0649 \u0639\u0634\u0631\u0629 \u0623\u0634\u062E\u0627\u0635.",
      price_unit: "hour",
      base_minor: 85500,
      capacity: 10,
      min_hours: 2,
      max_hours: 4,
      open_hour: 9,
      close_hour: 23,
      booking_mode: "instant",
      inventory: "unit",
      units: 1,
      tags: ["dhow", "boat", "kuwait"],
      image: "yacht",
      cancellation: tiers(48, 24)
    }
  ];
  var PRICE_RULES = [
    // Weekend applies on the listing country's own weekend days.
    { id: "pr_wkd_marine", category: "marine", listing_id: null, kind: "weekend", adjust_bp: 2e3, code: null, valid_from: "2026-01-01", valid_to: "2099-01-01" },
    { id: "pr_wkd_desert", category: "desert", listing_id: null, kind: "weekend", adjust_bp: 1500, code: null, valid_from: "2026-01-01", valid_to: "2099-01-01" },
    { id: "pr_hol_all", category: null, listing_id: null, kind: "holiday", adjust_bp: 2500, code: null, valid_from: "2026-01-01", valid_to: "2099-01-01" },
    { id: "pr_winter", category: "desert", listing_id: null, kind: "season", adjust_bp: 1e3, code: null, valid_from: "2026-11-01", valid_to: "2027-03-31" },
    { id: "pr_promo", category: null, listing_id: null, kind: "promo", adjust_bp: -1e3, code: "WAHA10", valid_from: "2026-01-01", valid_to: "2099-01-01" }
  ];
  var COMMISSION_RULES = [
    { id: "cm_global", scope: "global", category: null, country_code: null, supplier_id: null, percent_bp: 1500, fixed_minor: 0, version: 1, active: true },
    { id: "cm_marine_ae", scope: "category", category: "marine", country_code: "AE", supplier_id: null, percent_bp: 1200, fixed_minor: 0, version: 1, active: true },
    { id: "cm_mobility", scope: "category", category: "mobility", country_code: "AE", supplier_id: null, percent_bp: 1800, fixed_minor: 0, version: 1, active: true },
    { id: "cm_maryam", scope: "supplier", category: null, country_code: null, supplier_id: "sup_maryam", percent_bp: 1e3, fixed_minor: 0, version: 1, active: true }
  ];
  async function seedReference(tx) {
    for (const c of COUNTRIES) await tx.insert("country", c);
    for (const c of CURRENCIES) await tx.insert("currency", c);
    for (const h of HOLIDAYS) await tx.insert("holiday", { id: `${h.country_code}:${h.date}`, ...h });
    for (const t2 of TAX_RULES) await tx.insert("tax_rule", t2);
    for (const s of SUPPLIERS) await tx.insert("supplier", { ...s, status: "approved", rating_sum: 0, rating_count: 0, bookings: 0, cancellations: 0, declines: 0 });
    for (const l of LISTINGS) {
      const { units, ...row } = l;
      await tx.insert("listing", { ...row, status: "live" });
      for (let i = 1; i <= units; i++) {
        await tx.insert("unit", { id: `${l.id}_u${i}`, listing_id: l.id, name: units > 1 ? `${l.title_en} #${i}` : l.title_en, kind: l.inventory, capacity: l.capacity });
      }
    }
    for (const r of PRICE_RULES) await tx.insert("price_rule", r);
    for (const r of COMMISSION_RULES) await tx.insert("commission_rule", r);
    const staff = [
      { id: "p_ops_huda", kind: "staff", name: "Huda (Operations)", roles: ["ops"] },
      { id: "p_fin_omar", kind: "staff", name: "Omar (Finance)", roles: ["finance"] },
      { id: "p_fin_lina", kind: "staff", name: "Lina (Finance controller)", roles: ["finance"] },
      { id: "p_exec", kind: "staff", name: "Founder", roles: ["exec"] }
    ];
    for (const p of staff) await tx.insert("party", { ...p, email: null, phone: null, locale: "en", verified: true, created_at: "2026-01-01T00:00:00.000Z" });
    for (const s of SUPPLIERS) await tx.insert("party", { id: `p_${s.id}`, kind: "supplier", name: s.name_en, roles: ["supplier"], supplier_id: s.id, email: null, phone: s.phone, locale: "ar", verified: true, created_at: "2026-01-01T00:00:00.000Z" });
    await tx.insert("settings", { id: "psp", mode: "ok", confirm_crash: false, tamper_settlement: false });
  }

  // core/scenarios.ts
  var DEMO_NOW = "2026-12-17T08:00:00.000Z";
  var APPENDIX_A_REQUEST = "\u0623\u0628\u0627 \u0623\u0631\u062A\u0628 \u0648\u064A\u0643\u0646\u062F \u0645\u0645\u064A\u0632 \u0641\u064A \u062F\u0628\u064A\u060C \u0646\u062D\u0646 \u0666 \u0623\u0634\u062E\u0627\u0635\u060C \u0648\u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629 \u062A\u0642\u0631\u064A\u0628\u0627\u064B \u0661\u0665 \u0623\u0644\u0641 \u062F\u0631\u0647\u0645";
  var OPS = { party_id: "p_ops_huda", roles: ["ops"] };
  var FIN1 = { party_id: "p_fin_omar", roles: ["finance"] };
  var FIN2 = { party_id: "p_fin_lina", roles: ["finance"] };
  var supplierActor = (sid) => ({ party_id: `p_${sid}`, roles: ["supplier"] });
  var CheckFailed = class extends Error {
  };
  function check(cond, msg) {
    if (!cond) throw new CheckFailed(msg);
  }
  async function expectCode(p, code) {
    try {
      await p;
    } catch (e) {
      check(e?.code === code, `expected ${code}, got ${e?.code ?? e?.message}`);
      return e;
    }
    throw new CheckFailed(`expected ${code}, but the call succeeded`);
  }
  async function freshEngine(store, now = DEMO_NOW) {
    await store.tx((tx) => seedReference(tx));
    const e = new Engine(store, { now: () => now });
    return { e, rt: new AgentRuntime(e) };
  }
  var phoneSeq = 0;
  async function customer(e, name = "Noura Al Mansoori", locale = "ar") {
    const phone = `+97150${String(1e6 + ++phoneSeq * 7919 % 8999999).padStart(7, "0")}${Math.floor(Math.random() * 10)}`;
    const p = await e.register({ name, email: `${name.split(" ")[0].toLowerCase()}@example.com`, phone, locale });
    const sms = (await e.store.find("notification", { party_id: p.id, channel: "sms" }))[0];
    const code = /(\d{6})/.exec(sms.body_en)[1];
    await e.verifyOtp(p.id, code);
    return { party_id: p.id, roles: ["customer"] };
  }
  async function book(e, a, comps, key = Math.random().toString(36).slice(2)) {
    const q = await e.quote(a, comps);
    await e.hold(a, q.id, `h-${key}`);
    const out = await e.checkout(a, q.id, `c-${key}`);
    return { quote: q, out, booking_id: out.booking_id };
  }
  var sat = localToIso;
  var SAT = "2026-12-19";
  var SUN = "2026-12-20";
  async function ledgerBalanced(e) {
    const tb = await e.trialBalance();
    for (const [cur, v] of Object.entries(tb.totals_by_currency)) check(v === 0, `trial balance in ${cur} is ${v}, expected 0`);
    return tb;
  }
  var SCENARIOS = [
    {
      id: "appendix-a",
      brief_ref: "Appendix A",
      title: "End-to-end: Arabic request to executive dashboard",
      async run(store) {
        const { e, rt } = await freshEngine(store);
        const steps = [];
        const cust = await customer(e);
        steps.push({ step: "register_verify", party: cust.party_id });
        const parsed = parseRequest(APPENDIX_A_REQUEST, "2026-12-17");
        check(parsed.party_size === 6 && parsed.budget_major === 15e3 && parsed.city === "Dubai", `parse: ${JSON.stringify(parsed)}`);
        check(parsed.dates[0] === SAT && parsed.dates[1] === SUN, `weekend dates ${parsed.dates}`);
        steps.push({ step: "understand", parsed });
        const plan = await rt.execute("concierge", "propose_weekend_itineraries", { party_size: 6, budget_aed: 15e3, first_date: SAT, second_date: SUN, city: "Dubai" }, cust);
        check(plan.options?.length >= 2, `expected at least 2 itineraries, got ${plan.options?.length}`);
        const pick = plan.options.find((o) => o.within_budget);
        check(pick, "no itinerary within budget");
        const quote = await e.getQuote(pick.option_id);
        check(quote.total_minor <= 15e5, "chosen option over budget");
        const suppliers = new Set(quote.lines.map((l) => l.supplier_id));
        check(suppliers.size >= 3, "itinerary should span several suppliers");
        steps.push({ step: "itinerary", option: pick.label_en, total: fmt(quote.total_minor, "AED"), components: quote.lines.length, suppliers: suppliers.size });
        const pending = await rt.execute("concierge", "request_booking", { option_id: pick.option_id }, cust);
        check(pending.status === "confirmation_required", "agent must not book without customer confirmation");
        check((await e.store.find("reservation", { status: "held" })).length === 0, "nothing may be held before the customer confirms");
        const held = await rt.confirm(pending.action_id, cust);
        check(held.status === "held" && held.reservations.length === quote.lines.length, "all components held together");
        steps.push({ step: "inventory_hold", held: held.reservations.length, expires_at: held.expires_at });
        const paid = await e.checkout(cust, pick.option_id, "appendix-a-pay");
        check(paid.status === "confirmed", `payment outcome ${paid.status}`);
        const items = await e.store.find("booking_item", { booking_id: paid.booking_id });
        check(items.length === quote.lines.length, "one booking item per component");
        steps.push({ step: "payment_and_master_booking", booking_id: paid.booking_id, items: items.length });
        const supplierMsgs = (await e.store.find("notification", { channel: "whatsapp" })).filter((n) => n.supplier_id && n.actions);
        check(supplierMsgs.length === items.length, "one supplier instruction per item");
        const custMsgs = await e.store.find("notification", { party_id: cust.party_id, channel: "whatsapp" });
        check(custMsgs.length >= 1, "customer confirmation sent");
        steps.push({ step: "supplier_instructions_and_confirmation", supplier_messages: supplierMsgs.length });
        const exc = await rt.execute("operations", "list_exceptions", {}, OPS);
        check(exc.items.length === items.length, "ops sees every item awaiting acknowledgement");
        for (const i of items) await e.supplierRespond(supplierActor(i.supplier_id), i.id, "accept");
        steps.push({ step: "ops_monitoring", awaiting_before: exc.items.length, awaiting_after: (await e.store.find("booking_item", { status: ["awaiting_ack", "awaiting_supplier"] })).length });
        const st = await e.bookingStatement(paid.booking_id);
        const pos = st.position;
        const sum = (pre) => Object.entries(pos).filter(([k]) => k.startsWith(pre)).reduce((a, [, v]) => a + v, 0);
        check(pos[ACC.clearing("AED")] === quote.total_minor, "payment recorded in clearing");
        check((pos[ACC.funds("AED")] ?? 0) === 0, "customer funds fully allocated");
        const commission = -sum("R:commission"), vat = -sum("L:vat"), supplier = -sum("L:supplier");
        check(commission + vat + supplier === quote.total_minor, "split adds up to what the customer paid");
        await ledgerBalanced(e);
        steps.push({ step: "ledger", paid: quote.total_minor, commission, vat_on_commission: vat, supplier_liabilities: supplier });
        e.advance(4 * 24);
        const completed = await e.completeDue();
        check(completed === items.length, "all items completed after the weekend");
        const fb = (await e.store.find("notification", { party_id: cust.party_id })).find((n) => n.kind === "feedback_request");
        check(fb && fb.body_en.startsWith("Noura") && fb.body_ar.startsWith("Noura"), "personalised feedback request");
        await e.submitFeedback(cust, paid.booking_id, items.map((i, k) => ({ item_id: i.id, stars: k === 0 ? 4 : 5 })));
        const rated = await e.store.find("supplier");
        check(rated.filter((s) => s.rating_count > 0).length === suppliers.size, "supplier analytics updated");
        steps.push({ step: "feedback", feedback_request_en: fb.body_en });
        const settle = await e.settleAndReconcile();
        check(settle.cases.length === 0, "settlement matches");
        const payouts = await e.payoutBatch(FIN1);
        check(payouts.length === suppliers.size, "one payout per supplier");
        const m = await metrics(e);
        check(m.gmv === quote.total_minor && m.bookings === 1, "executive metrics reflect the booking");
        await ledgerBalanced(e);
        steps.push({ step: "executive_dashboard", gmv: m.gmv, net_revenue: m.net_revenue, payouts: payouts.length });
        return { steps };
      }
    },
    {
      id: "ec-01",
      brief_ref: "17.1",
      title: "Customer pays but booking confirmation fails",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const q = await e.quote(a, [{ listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6 }]);
        await e.hold(a, q.id, "h1");
        await e.store.update("settings", "psp", { confirm_crash: true });
        const r = await e.checkout(a, q.id, "c1");
        check(r.status === "processing", "customer sees processing, not an error");
        check((await e.store.find("booking")).length === 0, "confirmation rolled back as one unit");
        const i = (await e.store.find("payment_intent", { quote_id: q.id }))[0];
        check(i.status === "captured", "payment recorded before confirmation");
        const rec = await e.recoverOrphans();
        check(rec[0]?.status === "confirmed", "recovery job confirms the booking");
        const b2 = await customer(e, "Saeed Al Ketbi");
        const q2 = await e.quote(a, [{ listing_id: "ls_azure62", starts_at: sat(SUN, 16, "AE"), hours: 3, party_size: 6 }]);
        await e.hold(a, q2.id, "h2");
        await e.store.update("settings", "psp", { confirm_crash: true });
        check((await e.checkout(a, q2.id, "c2")).status === "processing", "processing");
        e.advance(0.25);
        const q3 = await e.quote(b2, [{ listing_id: "ls_azure62", starts_at: sat(SUN, 16, "AE"), hours: 3, party_size: 6 }]);
        await e.hold(b2, q3.id, "h3");
        const rec2 = await e.recoverOrphans();
        check(rec2[0]?.status === "refunded", `expected refund, got ${rec2[0]?.status}`);
        await ledgerBalanced(e);
        const funds = (await e.trialBalance()).accounts.find((x) => x.account === ACC.funds("AED"));
        check(!funds || funds.balance === 0, "no customer money left unallocated");
        return { first: rec[0], second: rec2[0] };
      }
    },
    {
      id: "ec-02",
      brief_ref: "17.2",
      title: "Supplier becomes unavailable after payment (WAHA guarantee)",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [
          { listing_id: "ls_noor44", starts_at: sat(SUN, 16, "AE"), hours: 3, party_size: 6 },
          { listing_id: "ls_dunedinner", starts_at: sat(SAT, 16, "AE"), hours: 4, party_size: 6 }
        ]);
        const items = await e.store.find("booking_item", { booking_id });
        const yacht = items.find((i) => i.listing_id === "ls_noor44");
        await e.supplierRespond(supplierActor("sup_pearl"), yacht.id, "decline");
        check((await e.store.get("booking", booking_id)).status === "needs_attention", "booking flagged");
        const alts = await e.alternatives("ls_noor44", yacht.starts_at, 3, 6);
        check(alts.some((x) => x.listing_id === "ls_azure62"), "live equivalent offered");
        const r = await e.resolveFailure(a, yacht.id, { action: "rebook", listing_id: "ls_azure62" });
        check(r.status === "rebooked" && r.waha_absorbed_minor > 0, "WAHA absorbs the higher price");
        const desert = items.find((i) => i.listing_id === "ls_dunedinner");
        check((await e.store.get("booking_item", desert.id)).status === "awaiting_ack", "other items untouched");
        const tb = await ledgerBalanced(e);
        const g = tb.accounts.find((x) => x.account === ACC.guarantee("AED"));
        check(g?.balance === r.waha_absorbed_minor, "guarantee cost visible in the ledger");
        return { rebooked: r, guarantee_cost: fmt(r.waha_absorbed_minor, "AED") };
      }
    },
    {
      id: "ec-03",
      brief_ref: "17.3",
      title: "Two customers book the same inventory at the same moment",
      async run(store) {
        const { e } = await freshEngine(store);
        const n = 20;
        const people = [];
        for (let k = 0; k < n; k++) people.push(await customer(e, `Guest ${k}`, "en"));
        const quotes = [];
        for (const p of people) quotes.push(await e.quote(p, [{ listing_id: "ls_azure62", starts_at: sat(SAT, 18, "AE"), hours: 4, party_size: 8 }]));
        const results = await Promise.allSettled(quotes.map((q, k) => e.hold(people[k], q.id, `race-${k}`)));
        const won = results.filter((r) => r.status === "fulfilled").length;
        const lost = results.filter((r) => r.status === "rejected" && r.reason.code === "SLOT_UNAVAILABLE").length;
        check(won === 1, `exactly one hold must win, got ${won}`);
        check(lost === n - 1, `every loser gets SLOT_UNAVAILABLE, got ${lost}`);
        const active = await e.store.find("reservation", { unit_id: "ls_azure62_u1", status: ["held", "confirmed"] });
        check(active.length === 1, "one reservation in the database");
        const alt = await e.alternatives("ls_azure62", sat(SAT, 18, "AE"), 4, 8);
        check(alt.length > 0, "loser is shown alternatives");
        return { attempts: n, won, lost, store: store.kind, alternatives: alt.map((x) => x.title_en) };
      }
    },
    {
      id: "pool",
      brief_ref: "\xA75 inventory",
      title: "Seat-based inventory never oversells",
      async run(store) {
        const { e } = await freshEngine(store);
        const starts = sat(SAT, 16, "AE");
        const people = [];
        for (let k2 = 0; k2 < 12; k2++) people.push(await customer(e, `Seat Guest ${k2}`, "en"));
        const quotes = [];
        for (const p of people) quotes.push(await e.quote(p, [{ listing_id: "ls_shared", starts_at: starts, hours: 5, party_size: 4 }]));
        const res = await Promise.allSettled(quotes.map((q, k2) => e.hold(people[k2], q.id, `pool-${k2}`)));
        const won = res.filter((r) => r.status === "fulfilled").length;
        check(won === 10, `40 seats / 4 per party = 10 holds, got ${won}`);
        const slot = (await e.store.find("pool_slot"))[0];
        check(slot.booked === 40 && slot.capacity === 40, `slot ${slot.booked}/${slot.capacity}`);
        const k = res.findIndex((r) => r.status === "fulfilled");
        await e.checkout(people[k], quotes[k].id, "pay");
        const b = (await e.store.find("booking"))[0];
        const it = (await e.store.find("booking_item", { booking_id: b.id }))[0];
        await e.cancelItem(people[k], b.id, it.id, { key: "cx" });
        check((await e.store.find("pool_slot"))[0].booked === 36, "cancellation returns seats");
        return { capacity: 40, party: 4, attempts: 12, holds: won };
      }
    },
    {
      id: "ec-04",
      brief_ref: "17.4",
      title: "Supplier changes price after a quote",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const comp = [{ listing_id: "ls_chefmaryam", starts_at: sat(SAT, 19, "AE"), hours: 3, party_size: 6 }];
        const q = await e.quote(a, comp);
        const q2 = await e.quote(a, [{ ...comp[0], starts_at: sat(SUN, 19, "AE") }]);
        await e.updateListingPrice(supplierActor("sup_maryam"), "ls_chefmaryam", 18e4);
        await expectCode(e.updateListingPrice(supplierActor("sup_pearl"), "ls_chefmaryam", 1e3), "FORBIDDEN");
        await e.hold(a, q.id, "h");
        const paid = await e.checkout(a, q.id, "c");
        const i = (await e.store.find("payment_intent", { quote_id: q.id }))[0];
        check(i.amount_minor === q.total_minor && q.total_minor === 157500, "customer pays the quoted price (AED 1,500 + VAT)");
        e.advance(1);
        await expectCode(e.hold(a, q2.id, "h2"), "QUOTE_EXPIRED");
        const rq = await e.requote(a, q2.id);
        check(rq.price_changed && rq.old_total_minor === 157500 && rq.new_total_minor === 189e3, `requote shows old and new: ${rq.old_total_minor} -> ${rq.new_total_minor}`);
        return { booked_at: fmt(q.total_minor, "AED"), booking: paid.booking_id, requote: { old: fmt(rq.old_total_minor, "AED"), new: fmt(rq.new_total_minor, "AED") } };
      }
    },
    {
      id: "ec-05",
      brief_ref: "17.5",
      title: "Partial cancellation with proportional reversal",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [
          { listing_id: "ls_dunedinner", starts_at: sat("2026-12-26", 16, "AE"), hours: 4, party_size: 6 },
          { listing_id: "ls_vclass", starts_at: sat("2026-12-26", 15, "AE"), hours: 6, party_size: 6 }
        ]);
        const items = await e.store.find("booking_item", { booking_id });
        const car = items.find((i) => i.listing_id === "ls_vclass");
        const preview = await e.cancelItem(a, booking_id, car.id, { preview: true });
        check(preview.refund_pct === 100, "more than 24h ahead: full refund under this supplier policy");
        const r = await e.cancelItem(a, booking_id, car.id, { key: "k1" });
        check(r.refund_minor === car.gross_minor, "refund amount");
        check((await e.store.get("booking", booking_id)).status === "partially_cancelled", "booking partially cancelled");
        const st = await e.bookingStatement(booking_id);
        const supAcc = ACC.supplier("sup_luxride", "AED");
        check((st.position[supAcc] ?? 0) === 0, "chauffeur liability fully reversed");
        await ledgerBalanced(e);
        e.advance(24 * 9 - 30);
        const late = await e.cancelItem(a, booking_id, items.find((i) => i.listing_id === "ls_dunedinner").id, { preview: true });
        check(late.refund_pct === 50, `expected 50% tier, got ${late.refund_pct}`);
        return { preview, refunded: fmt(r.refund_minor, "AED"), late_preview: late };
      }
    },
    {
      id: "ec-06",
      brief_ref: "17.6",
      title: "Payment provider unavailable",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const q = await e.quote(a, [{ listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6 }]);
        const h = await e.hold(a, q.id, "h");
        e.psp.mode = "down";
        const err = await expectCode(e.checkout(a, q.id, "pay-1"), "PAYMENT_PROVIDER_UNAVAILABLE");
        check(err.detail.holds_until > h.expires_at, "holds extended once");
        check(e.psp.lines.length === 0, "no charge recorded");
        e.psp.mode = "ok";
        const ok = await e.checkout(a, q.id, "pay-1");
        const again = await e.checkout(a, q.id, "pay-1");
        check(ok.status === "confirmed" && again.booking_id === ok.booking_id, "retry is idempotent");
        check(e.psp.lines.filter((l) => l.type === "capture").length === 1, "exactly one charge");
        return { holds_until: err.detail.holds_until, booking: ok.booking_id, charges: 1 };
      }
    },
    {
      id: "ec-09",
      brief_ref: "17.9",
      title: "Supplier fails to acknowledge in time",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [{ listing_id: "ls_vclass", starts_at: sat(SAT, 15, "AE"), hours: 6, party_size: 6 }]);
        check((await e.escalateOverdue()).length === 0, "nothing overdue yet");
        e.advance(0.6);
        const late = await e.escalateOverdue();
        check(late.length === 1, "escalated to operations");
        check((await e.store.find("notification", { channel: "ops" })).length === 1, "ops alert created");
        return { booking_id, escalated: late };
      }
    },
    {
      id: "ec-10",
      brief_ref: "17.10",
      title: "AI recommends an experience that is then taken",
      async run(store) {
        const { e, rt } = await freshEngine(store);
        const a = await customer(e);
        const other = await customer(e, "Rashid Al Nuaimi");
        const plan = await rt.execute("concierge", "propose_weekend_itineraries", { party_size: 6, budget_aed: 15e3, first_date: SAT, second_date: SUN }, a);
        const opt = plan.options[0];
        const q = await e.getQuote(opt.option_id);
        const yachtLine = q.lines.find((l) => l.category === "marine" && l.listing_id !== "ls_jetski") ?? q.lines[0];
        await book(e, other, [{ listing_id: yachtLine.listing_id, starts_at: yachtLine.starts_at, hours: yachtLine.hours, party_size: yachtLine.party_size }]);
        const pending = await rt.execute("concierge", "request_booking", { option_id: opt.option_id }, a);
        const err = await expectCode(rt.confirm(pending.action_id, a), "SLOT_UNAVAILABLE");
        check((await e.store.find("reservation", { status: "held" })).length === 0, "nothing partially held");
        const calls = await e.store.find("agent_tool_call", { agent: "concierge" });
        check(calls.length >= 2, "tool calls logged");
        return { message: err.message, logged_calls: calls.length };
      }
    },
    {
      id: "ec-11",
      brief_ref: "17.11",
      title: "Arabic and mixed-language requests",
      async run() {
        const p1 = parseRequest(APPENDIX_A_REQUEST, "2026-12-17");
        check(p1.party_size === 6 && p1.budget_major === 15e3, "Appendix A sentence");
        const p2 = parseRequest("\u0627\u0628\u064A yacht \u0641\u064A Dubai \u0628\u0627\u062C\u0631 \u062D\u0642 8 \u0627\u0634\u062E\u0627\u0635 budget 9000 AED", "2026-12-17");
        check(p2.party_size === 8 && p2.budget_major === 9e3 && p2.city === "Dubai" && p2.dates[0] === "2026-12-18", `mixed: ${JSON.stringify(p2)}`);
        check(p2.concepts.includes("yacht") && p2.language === "mixed", "yacht concept from English word inside Arabic");
        const p3 = parseRequest("\u0646\u0628\u063A\u0649 \u0631\u062D\u0644\u0629 \u0635\u062D\u0631\u0627\u0621 \u0645\u0639 \u0639\u0634\u0627 \u0644\u0639\u0634\u0631\u0629 \u0627\u0634\u062E\u0627\u0635 \u0627\u0644\u062C\u0645\u0639\u0629", "2026-12-17");
        check(p3.concepts.includes("desert") && p3.concepts.includes("dinner"), `concepts ${p3.concepts}`);
        return { appendix_a: p1, mixed: p2, gulf: p3 };
      }
    },
    {
      id: "ec-13",
      brief_ref: "17.13",
      title: "Refund initiated twice",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [{ listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6 }]);
        const item = (await e.store.find("booking_item", { booking_id }))[0];
        const [r1, r2] = await Promise.all([e.requestRefund(OPS, item.id, 5e4, "goodwill", "dup-key"), e.requestRefund(OPS, item.id, 5e4, "goodwill", "dup-key")]);
        check(r1.refund_id === r2.refund_id, "second request returns the first refund");
        check((await e.store.find("refund", { item_id: item.id })).length === 1, "one refund row");
        const big = await e.requestRefund(OPS, item.id, item.gross_minor - 5e4, "dispute", "k2");
        check(big.status === "awaiting_approval", "large refund needs approval");
        await expectCode(e.approveRefund(OPS, big.refund_id), "FORBIDDEN");
        await e.approveRefund(FIN1, big.refund_id);
        await expectCode(e.requestRefund(OPS, item.id, 100, "again", "k3"), "REFUND_EXCEEDS_PAID");
        check(e.psp.lines.filter((l) => l.type === "refund").length === 2, "two provider refunds in total");
        await ledgerBalanced(e);
        return { first: r1, approval: big.status };
      }
    },
    {
      id: "ec-14",
      brief_ref: "17.14",
      title: "Bookings that cross a public holiday, other countries and currencies",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const q = await e.quote(a, [{ listing_id: "ls_vclass", starts_at: sat("2026-12-31", 22, "AE"), hours: 4, party_size: 4 }]);
        const l = q.lines[0];
        check(l.net_minor === 2 * 18e3 + 2 * 22500, `holiday applies to the holiday hours only: ${l.net_minor}`);
        check(l.price_rules.some((r) => r.kind === "holiday"), "rule recorded on the quote line");
        const sa = await e.quote(a, [{ listing_id: "ls_tuwaiq", starts_at: sat("2027-02-22", 14, "SA"), hours: 6, party_size: 4 }]);
        check(sa.currency === "SAR" && sa.lines[0].tax_rate_bp === 1500, "Saudi VAT 15%");
        check(sa.lines[0].price_rules.some((r) => r.kind === "holiday"), "Saudi Founding Day uplift");
        const fri = await e.quote(a, [{ listing_id: "ls_tuwaiq", starts_at: sat("2027-01-15", 14, "SA"), hours: 6, party_size: 4 }]);
        check(fri.lines[0].price_rules.some((r) => r.kind === "weekend"), "Friday is weekend in KSA");
        const uaeFri = await e.quote(a, [{ listing_id: "ls_dunedinner", starts_at: sat("2027-01-15", 16, "AE"), hours: 4, party_size: 4 }]);
        check(!uaeFri.lines[0].price_rules.some((r) => r.kind === "weekend"), "Friday is a working day in the UAE");
        const kw = await e.quote(a, [{ listing_id: "ls_kwcruise", starts_at: sat("2027-01-12", 17, "KW"), hours: 2, party_size: 6 }]);
        check(kw.currency === "KWD" && kw.total_minor === 171e3 && /171\.000/.test(fmt(kw.total_minor, "KWD")), `KWD 3 decimals: ${fmt(kw.total_minor, "KWD")}`);
        await expectCode(e.quote(a, [{ listing_id: "ls_kwcruise", starts_at: sat("2027-01-12", 17, "KW"), hours: 2, party_size: 6 }, { listing_id: "ls_noor44", starts_at: sat("2027-01-12", 17, "AE"), hours: 2, party_size: 6 }]), "MIXED_CURRENCY");
        return { uae_holiday: l.breakdown, ksa: fmt(sa.total_minor, "SAR"), kuwait: fmt(kw.total_minor, "KWD") };
      }
    },
    {
      id: "ec-18",
      brief_ref: "17.18",
      title: "AI agent attempts an action outside its permissions",
      async run(store) {
        const { e, rt } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [{ listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6 }]);
        const item = (await e.store.find("booking_item", { booking_id }))[0];
        await expectCode(rt.execute("concierge", "issue_refund", { item_id: item.id, amount_aed: 5e3 }, a), "AGENT_TOOL_FORBIDDEN");
        await expectCode(rt.execute("concierge", "change_commission", { rule_id: "cm_global", percent: 0 }, a), "AGENT_TOOL_FORBIDDEN");
        const p = await rt.execute("concierge", "cancel_booking_item", { booking_id, item_id: item.id }, a);
        check(p.status === "confirmation_required", "effect needs customer confirmation");
        check((await e.store.get("booking_item", item.id)).status !== "cancelled", "nothing cancelled yet");
        await expectCode(rt.confirm(p.action_id, { party_id: "someone_else", roles: ["customer"] }), "FORBIDDEN");
        const refused = await e.store.find("agent_tool_call", { outcome: "refused" });
        const audits = (await e.store.find("audit_event")).filter((x) => x.action.startsWith("denied.agent"));
        check(refused.length === 2 && audits.length === 2, "refusals logged with agent, tool and input");
        return { refused: refused.map((r) => r.tool) };
      }
    },
    {
      id: "ec-19",
      brief_ref: "17.19",
      title: "Malicious user manipulates commission values",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const comp = { listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6, commission_bp: 0, net_minor: 1 };
        const q = await e.quote(a, [comp]);
        check(q.lines[0].commission_bp === 1200 && q.lines[0].net_minor > 1, "client-sent values ignored");
        await expectCode(e.requestCommissionChange(a, "cm_marine_ae", 0, "hack"), "FORBIDDEN");
        const c = await e.requestCommissionChange(FIN1, "cm_marine_ae", 1e3, "winter promotion");
        await expectCode(e.approveCommissionChange(FIN1, c.id), "FOUR_EYES");
        await e.approveCommissionChange(FIN2, c.id);
        const q2 = await e.quote(a, [{ ...comp, starts_at: sat(SUN, 16, "AE") }]);
        check(q2.lines[0].commission_bp === 1e3 && q2.lines[0].commission_rule_id === "cm_marine_ae@v2", "new version used");
        check((await e.store.get("quote_line", q.lines[0].id)).commission_bp === 1200, "existing quotes keep their rule version");
        const denied = (await e.store.find("audit_event")).filter((x) => x.action === "denied.commission.change");
        check(denied.length === 1 && denied[0].actor_id === a.party_id, "rejected attempt logged with actor");
        return { new_rule: "cm_marine_ae@v2", denied: denied.length };
      }
    },
    {
      id: "ec-20",
      brief_ref: "17.20",
      title: "Reconciliation discrepancy",
      async run(store) {
        const { e } = await freshEngine(store);
        const a = await customer(e);
        const { booking_id } = await book(e, a, [{ listing_id: "ls_noor44", starts_at: sat(SAT, 16, "AE"), hours: 3, party_size: 6 }]);
        e.psp.tamperNext = true;
        const s = await e.settleAndReconcile();
        check(s.cases.length === 1 && s.cases[0].difference_minor === -5e3, "case opened for the AED 50 shortfall");
        check((await e.store.get("booking", booking_id)).payout_hold, "payout paused");
        e.advance(24 * 3);
        await e.completeDue();
        check((await e.payoutBatch(FIN1)).length === 0, "no payout while the case is open");
        await expectCode(e.resolveReconCase(OPS, s.cases[0].id, "x"), "FORBIDDEN");
        await e.resolveReconCase(FIN1, s.cases[0].id, "Provider confirmed short settlement; claim raised");
        const tb = await ledgerBalanced(e);
        const susp = tb.accounts.find((x) => x.account === ACC.suspense("AED"));
        check(!susp || susp.balance === 0, "suspense cleared by an adjusting entry");
        check((await e.payoutBatch(FIN1)).length === 1, "payout released");
        await expectCode(e.store.update("journal_line", (await e.store.find("journal_line"))[0].id, { amount_minor: 0 }), "LEDGER_IMMUTABLE");
        return { case: s.cases[0].id, receivable: tb.accounts.find((x) => x.account.startsWith("A:psp_receivable"))?.balance };
      }
    },
    {
      id: "ledger",
      brief_ref: "\xA710 ledger",
      title: "Ledger invariants enforced by the store",
      async run(store) {
        const { e } = await freshEngine(store);
        await expectCode(store.tx((tx) => e.post(tx, "bad", {}, [{ account: "A:bank:AED", amount: 100 }, { account: "R:commission:AED", amount: -99 }], "AED")), "LEDGER_UNBALANCED");
        check((await store.find("journal_entry")).length === 0, "unbalanced entry rolled back");
        await expectCode(store.tx((tx) => e.post(tx, "bad", {}, [{ account: "A:bank:AED", amount: 100.5 }, { account: "R:commission:AED", amount: -100.5 }], "AED")), "NOT_INTEGER");
        await store.tx((tx) => e.post(tx, "ok", {}, [{ account: "A:bank:AED", amount: 100 }, { account: "R:commission:AED", amount: -100 }], "AED"));
        const entry = (await store.find("journal_entry"))[0];
        await expectCode(store.update("journal_entry", entry.id, { memo: "edited" }), "LEDGER_IMMUTABLE");
        return { ok: true };
      }
    }
  ];
  async function runScenario(def, store) {
    const t0 = Date.now();
    try {
      const evidence = await def.run(store);
      return { id: def.id, ref: def.brief_ref, title: def.title, ok: true, ms: Date.now() - t0, evidence };
    } catch (err) {
      return { id: def.id, ref: def.brief_ref, title: def.title, ok: false, ms: Date.now() - t0, error: `${err?.code ?? ""} ${err?.message}` };
    }
  }

  // core/history.ts
  var FIRST = ["Noura", "Fatima", "Mariam", "Hessa", "Shamma", "Alia", "Reem", "Latifa", "Ahmed", "Khalid", "Saeed", "Rashid", "Omar", "Hamdan", "Sultan", "Majid", "Sara", "Dana", "Yousef", "Faisal"];
  var LAST = ["Al Mansoori", "Al Ketbi", "Al Nuaimi", "Al Suwaidi", "Al Falasi", "Al Mazrouei", "Al Shamsi", "Al Dhaheri", "Al Hammadi", "Al Marri", "Al Qasimi", "Al Zaabi"];
  function rng(seed) {
    return () => {
      seed = (seed * 1664525 + 1013904223) % 4294967296;
      return seed / 4294967296;
    };
  }
  var PACKS = [
    { w: 3, comps: (d) => [{ listing_id: "ls_noor44", starts_at: localToIso(d, 16, "AE"), hours: 3, party_size: 6 }] },
    { w: 2, comps: (d) => [{ listing_id: "ls_azure62", starts_at: localToIso(d, 17, "AE"), hours: 4, party_size: 10 }, { listing_id: "ls_chefmaryam", starts_at: localToIso(d, 18, "AE"), hours: 3, party_size: 10 }] },
    { w: 3, comps: (d) => [{ listing_id: "ls_dunedinner", starts_at: localToIso(d, 16, "AE"), hours: 4, party_size: 8 }, { listing_id: "ls_vclass", starts_at: localToIso(d, 15, "AE"), hours: 6, party_size: 7 }] },
    { w: 3, comps: (d) => [{ listing_id: "ls_shared", starts_at: localToIso(d, 16, "AE"), hours: 5, party_size: 4 }] },
    { w: 2, comps: (d) => [{ listing_id: "ls_sunrise", starts_at: localToIso(d, 6, "AE"), hours: 3, party_size: 4 }] },
    { w: 2, comps: (d) => [{ listing_id: "ls_jetski", starts_at: localToIso(d, 11, "AE"), hours: 1, party_size: 2 }, { listing_id: "ls_jetski", starts_at: localToIso(d, 11, "AE"), hours: 1, party_size: 2 }] },
    { w: 1, comps: (d) => [{ listing_id: "ls_noor44", starts_at: localToIso(d, 18, "AE"), hours: 3, party_size: 8 }, { listing_id: "ls_catering", starts_at: localToIso(d, 19, "AE"), hours: 2, party_size: 8 }] },
    { w: 1, comps: (d) => [{ listing_id: "ls_escalade", starts_at: localToIso(d, 10, "AE"), hours: 8, party_size: 5 }] }
  ];
  async function buildDemo(store, opts = {}) {
    const days = opts.days ?? 28;
    const start = new Date(Date.parse(DEMO_NOW) - days * 864e5).toISOString();
    await store.tx((tx) => seedReference(tx));
    const t0 = Date.now();
    const e = new Engine(store, { now: () => opts.live ? new Date(Date.parse(start) + Date.now() - t0).toISOString() : start });
    const rand = rng(20261217);
    const pick = (a) => a[Math.floor(rand() * a.length)];
    const people = [];
    const weighted = PACKS.flatMap((p) => Array(p.w).fill(p));
    let k = 0;
    for (let day = 0; day < days; day++) {
      const n = 2 + Math.floor(rand() * 3);
      for (let j = 0; j < n; j++) {
        let who;
        if (people.length > 6 && rand() < 0.28) who = pick(people);
        else {
          const name = `${pick(FIRST)} ${pick(LAST)}`;
          const p = await e.register({ name, email: `guest${k}@example.com`, phone: `+9715${String(1e7 + k * 7907).slice(0, 8)}`, locale: rand() < 0.62 ? "ar" : "en" });
          const sms = (await store.find("notification", { party_id: p.id, channel: "sms" }))[0];
          await e.verifyOtp(p.id, /(\d{6})/.exec(sms.body_en)[1]);
          who = { party_id: p.id, roles: ["customer"] };
          people.push(who);
        }
        k++;
        const today = e.now().slice(0, 10);
        const date = addDays(today, 1 + Math.floor(rand() * 4));
        if (date > "2026-12-18") continue;
        try {
          const q = await e.quote(who, pick(weighted).comps(date));
          await e.hold(who, q.id, `hist-h-${k}`);
          await e.checkout(who, q.id, `hist-c-${k}`);
        } catch {
        }
      }
      e.advance(3);
      for (const it of await store.find("booking_item", { status: ["awaiting_ack", "awaiting_supplier"] })) {
        if (rand() < 0.015) {
          await e.supplierRespond(supplierActor(it.supplier_id), it.id, "decline");
          const b = await store.get("booking", it.booking_id);
          const alt = (await e.alternatives(it.listing_id, it.starts_at, Math.max(1, (Date.parse(it.ends_at) - Date.parse(it.starts_at)) / 36e5), it.party_size)).find((a) => a.starts_at === it.starts_at && a.listing_id !== it.listing_id);
          try {
            if (alt) await e.resolveFailure({ party_id: b.party_id, roles: ["customer"] }, it.id, { action: "rebook", listing_id: alt.listing_id });
            else await e.resolveFailure({ party_id: b.party_id, roles: ["customer"] }, it.id, { action: "refund" });
          } catch {
            await e.resolveFailure(OPS, it.id, { action: "refund" });
          }
        } else await e.supplierRespond(supplierActor(it.supplier_id), it.id, "accept");
      }
      const open = (await store.find("booking_item", { status: "confirmed" })).filter((i) => i.starts_at > e.now());
      if (open.length && rand() < 0.45) {
        const it = pick(open);
        const b = await store.get("booking", it.booking_id);
        await e.cancelItem({ party_id: b.party_id, roles: ["customer"] }, it.booking_id, it.id, { key: `hist-x-${it.id}` });
      }
      e.advance(21);
      await e.completeDue();
      for (const b of await store.find("booking", { status: "completed" })) {
        if (b.feedback_given || rand() < 0.35) continue;
        const items = (await store.find("booking_item", { booking_id: b.id })).filter((i) => i.status === "completed");
        await e.submitFeedback({ party_id: b.party_id, roles: ["customer"] }, b.id, items.map((i) => ({ item_id: i.id, stars: rand() < 0.7 ? 5 : rand() < 0.8 ? 4 : 3 })));
        await store.update("booking", b.id, { feedback_given: true });
      }
      if (day % 7 === 6) {
        await e.settleAndReconcile();
        await e.payoutBatch(FIN1);
      }
      await opts.onProgress?.((day + 1) / days);
    }
    const c = await e.requestCommissionChange(FIN1, "cm_mobility", 1700, "Match competitor chauffeur rates for winter");
    await e.approveCommissionChange(FIN2, c.id);
    await e.settleAndReconcile();
    const gap = (Date.parse(DEMO_NOW) - Date.parse(e.now())) / 36e5;
    e.advance(gap);
    return { e, rt: new AgentRuntime(e), customers: people.length };
  }

  // web/src/ui.ts
  var esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  var $ = (sel, root = document) => root.querySelector(sel);
  var $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
  var money = (minor, cur = "AED", lang = "en") => esc(fmt(minor, cur, lang));
  var moneyR = (minor, cur = "AED") => esc(`${cur} ${Math.round(minor / 100).toLocaleString("en")}`);
  var pct = (x, d = 1) => `${(x * 100).toFixed(d)}%`;
  var DOW_EN = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  var DOW_AR = ["\u0627\u0644\u0623\u062D\u062F", "\u0627\u0644\u0627\u062B\u0646\u064A\u0646", "\u0627\u0644\u062B\u0644\u0627\u062B\u0627\u0621", "\u0627\u0644\u0623\u0631\u0628\u0639\u0627\u0621", "\u0627\u0644\u062E\u0645\u064A\u0633", "\u0627\u0644\u062C\u0645\u0639\u0629", "\u0627\u0644\u0633\u0628\u062A"];
  var MON_EN = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var MON_AR = ["\u064A\u0646\u0627\u064A\u0631", "\u0641\u0628\u0631\u0627\u064A\u0631", "\u0645\u0627\u0631\u0633", "\u0623\u0628\u0631\u064A\u0644", "\u0645\u0627\u064A\u0648", "\u064A\u0648\u0646\u064A\u0648", "\u064A\u0648\u0644\u064A\u0648", "\u0623\u063A\u0633\u0637\u0633", "\u0633\u0628\u062A\u0645\u0628\u0631", "\u0623\u0643\u062A\u0648\u0628\u0631", "\u0646\u0648\u0641\u0645\u0628\u0631", "\u062F\u064A\u0633\u0645\u0628\u0631"];
  function when(iso, lang = "en", withDay = true) {
    const d = new Date(Date.parse(iso) + 4 * 36e5);
    const hh = String(d.getUTCHours()).padStart(2, "0"), mm = String(d.getUTCMinutes()).padStart(2, "0");
    if (lang === "ar") return `${withDay ? DOW_AR[d.getUTCDay()] + " " : ""}${d.getUTCDate()} ${MON_AR[d.getUTCMonth()]}\u060C ${hh}:${mm}`;
    return `${withDay ? DOW_EN[d.getUTCDay()] + " " : ""}${d.getUTCDate()} ${MON_EN[d.getUTCMonth()]}, ${hh}:${mm}`;
  }
  function countdown(toIso, nowIso) {
    const s = Math.max(0, Math.round((Date.parse(toIso) - Date.parse(nowIso)) / 1e3));
    return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
  }
  var pill = (text, kind = "info") => `<span class="pill ${kind}">${esc(text)}</span>`;
  var STATUS_LABEL = {
    awaiting_ack: ["Awaiting supplier", "\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0645\u0632\u0648\u0651\u062F", "warn"],
    awaiting_supplier: ["Supplier to accept", "\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0642\u0628\u0648\u0644 \u0627\u0644\u0645\u0632\u0648\u0651\u062F", "warn"],
    confirmed: ["Confirmed", "\u0645\u0624\u0643\u062F", "ok"],
    completed: ["Completed", "\u0645\u0643\u062A\u0645\u0644", "info"],
    cancelled: ["Cancelled", "\u0645\u0644\u063A\u0649", "muted"],
    supplier_failed: ["Supplier cannot deliver", "\u062A\u0639\u0630\u0651\u0631 \u0639\u0644\u0649 \u0627\u0644\u0645\u0632\u0648\u0651\u062F", "err"],
    replaced: ["Replaced", "\u062A\u0645 \u0627\u0644\u0627\u0633\u062A\u0628\u062F\u0627\u0644", "muted"],
    partially_cancelled: ["Partly cancelled", "\u0645\u0644\u063A\u0649 \u062C\u0632\u0626\u064A\u0627\u064B", "warn"],
    needs_attention: ["Needs attention", "\u064A\u062D\u062A\u0627\u062C \u0645\u062A\u0627\u0628\u0639\u0629", "err"]
  };
  function statusPill(st, lang = "en") {
    const s = STATUS_LABEL[st] ?? [st, st, "info"];
    return pill(lang === "ar" ? s[1] : s[0], s[2]);
  }
  var CAT = {
    marine: ["Sea", "\u0627\u0644\u0628\u062D\u0631", "sea"],
    desert: ["Desert", "\u0627\u0644\u0635\u062D\u0631\u0627\u0621", "desert"],
    dining: ["Dining", "\u0627\u0644\u0636\u064A\u0627\u0641\u0629", "dining"],
    mobility: ["Chauffeur", "\u0627\u0644\u0633\u0627\u0626\u0642", "mobility"]
  };
  function plate(listingId, category, cls = "") {
    const photo = {};
    const p = photo[listingId];
    return p ? `<div class="plate ${cls}" style="background-image:url(img/${p}.jpg)"></div>` : `<div class="plate art ${CAT[category]?.[2] ?? ""} ${cls}"><i></i></div>`;
  }
  function bars(rows, fmtv) {
    const max = Math.max(1, ...rows.map((r) => r.value));
    return `<div class="bars">${rows.map((r) => `<div class="bar"><span class="bl">${esc(r.label)}</span><span class="bt"><i style="width:${(r.value / max * 100).toFixed(1)}%"></i></span><span class="bv">${fmtv(r.value)}${r.note ? ` <small>${esc(r.note)}</small>` : ""}</span></div>`).join("")}</div>`;
  }
  function errText(err) {
    return err?.message ?? String(err);
  }

  // web/src/customer.ts
  var S = {
    screen: "welcome",
    partyId: "",
    msgs: [],
    busy: false,
    filters: null,
    hold: null,
    // { quote_id, expires_at, total, label }
    payState: "",
    payError: null,
    modal: null,
    aiMode: "checking"
  };
  var T = {
    en: {
      tagline: "Experiences across the Gulf, arranged in one conversation.",
      start: "Create your account",
      name: "Full name",
      mobile: "Mobile number",
      send: "Send code",
      otpTitle: "Enter the 6-digit code",
      otpHint: "Sent by SMS (simulated: see the notification above)",
      verify: "Verify",
      useCode: "Fill code from SMS",
      ask: "Message the concierge",
      chat: "Concierge",
      mybookings: "My bookings",
      bookThis: "Choose this weekend",
      within: "Within budget",
      over: "Over budget",
      confirmTitle: "Confirm before anything is booked",
      confirm: "Confirm and hold",
      heldFor: "Held for you",
      pay: "Pay",
      secure: "Simulated payment provider. No card is charged and no money moves.",
      booked: "Booking confirmed",
      none: "No bookings yet.",
      cancel: "Cancel this part",
      rate: "Rate",
      refund: "Refund this part",
      rebook: "Take this instead",
      thinking: "Checking live availability\u2026",
      perItem: "Cancellation, per experience",
      incl: "incl. VAT",
      interpreted: "Understood as"
    },
    ar: {
      tagline: "\u062A\u062C\u0627\u0631\u0628 \u0641\u064A \u0627\u0644\u062E\u0644\u064A\u062C\u060C \u0646\u0631\u062A\u0628\u0647\u0627 \u0644\u0643 \u0641\u064A \u0645\u062D\u0627\u062F\u062B\u0629 \u0648\u0627\u062D\u062F\u0629.",
      start: "\u0623\u0646\u0634\u0626 \u062D\u0633\u0627\u0628\u0643",
      name: "\u0627\u0644\u0627\u0633\u0645 \u0627\u0644\u0643\u0627\u0645\u0644",
      mobile: "\u0631\u0642\u0645 \u0627\u0644\u062C\u0648\u0627\u0644",
      send: "\u0623\u0631\u0633\u0644 \u0627\u0644\u0631\u0645\u0632",
      otpTitle: "\u0623\u062F\u062E\u0644 \u0627\u0644\u0631\u0645\u0632 \u0627\u0644\u0645\u0643\u0648\u0651\u0646 \u0645\u0646 \u0666 \u0623\u0631\u0642\u0627\u0645",
      otpHint: "\u0623\u064F\u0631\u0633\u0644 \u0628\u0631\u0633\u0627\u0644\u0629 \u0646\u0635\u064A\u0629 (\u0645\u062D\u0627\u0643\u0627\u0629: \u0627\u0646\u0638\u0631 \u0627\u0644\u0625\u0634\u0639\u0627\u0631 \u0623\u0639\u0644\u0627\u0647)",
      verify: "\u062A\u062D\u0642\u0642",
      useCode: "\u062A\u0639\u0628\u0626\u0629 \u0627\u0644\u0631\u0645\u0632 \u0645\u0646 \u0627\u0644\u0631\u0633\u0627\u0644\u0629",
      ask: "\u0627\u0643\u062A\u0628 \u0644\u0644\u0643\u0648\u0646\u0633\u064A\u0631\u062C",
      chat: "\u0627\u0644\u0643\u0648\u0646\u0633\u064A\u0631\u062C",
      mybookings: "\u062D\u062C\u0648\u0632\u0627\u062A\u064A",
      bookThis: "\u0627\u062E\u062A\u0631 \u0647\u0630\u0647 \u0627\u0644\u0639\u0637\u0644\u0629",
      within: "\u0636\u0645\u0646 \u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629",
      over: "\u0641\u0648\u0642 \u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629",
      confirmTitle: "\u0623\u0643\u0651\u062F \u0642\u0628\u0644 \u0623\u064A \u062D\u062C\u0632",
      confirm: "\u0623\u0643\u0651\u062F \u0648\u0627\u062D\u062C\u0632 \u0645\u0624\u0642\u062A\u0627\u064B",
      heldFor: "\u0645\u062D\u062C\u0648\u0632 \u0644\u0643",
      pay: "\u0627\u062F\u0641\u0639",
      secure: "\u0645\u0632\u0648\u0651\u062F \u062F\u0641\u0639 \u0645\u062D\u0627\u0643\u0649. \u0644\u0627 \u062A\u064F\u062E\u0635\u0645 \u0623\u064A \u0628\u0637\u0627\u0642\u0629 \u0648\u0644\u0627 \u062A\u062A\u062D\u0631\u0643 \u0623\u064A \u0623\u0645\u0648\u0627\u0644.",
      booked: "\u062A\u0645 \u062A\u0623\u0643\u064A\u062F \u0627\u0644\u062D\u062C\u0632",
      none: "\u0644\u0627 \u062A\u0648\u062C\u062F \u062D\u062C\u0648\u0632\u0627\u062A \u0628\u0639\u062F.",
      cancel: "\u0625\u0644\u063A\u0627\u0621 \u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621",
      rate: "\u0642\u064A\u0651\u0645",
      refund: "\u0627\u0633\u062A\u0631\u062F\u0627\u062F \u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621",
      rebook: "\u0627\u062E\u062A\u0631 \u0647\u0630\u0627 \u0627\u0644\u0628\u062F\u064A\u0644",
      thinking: "\u0646\u062A\u062D\u0642\u0642 \u0645\u0646 \u0627\u0644\u062A\u0648\u0641\u0631 \u0627\u0644\u0645\u0628\u0627\u0634\u0631\u2026",
      perItem: "\u0627\u0644\u0625\u0644\u063A\u0627\u0621 \u0644\u0643\u0644 \u062A\u062C\u0631\u0628\u0629",
      incl: "\u0634\u0627\u0645\u0644 \u0627\u0644\u0636\u0631\u064A\u0628\u0629",
      interpreted: "\u0641\u0647\u0645\u0646\u0627 \u0637\u0644\u0628\u0643 \u0647\u0643\u0630\u0627"
    }
  };
  var sampleFn = null;
  async function initAI() {
    try {
      const use = window.claude?.use;
      sampleFn = use ? await use("sample") : null;
    } catch {
      sampleFn = null;
    }
    S.aiMode = sampleFn ? "claude" : "offline";
  }
  function customerView(c) {
    return `<section class="cust">
    <div class="phone-wrap"><div class="phone" dir="${c.lang === "ar" ? "rtl" : "ltr"}" lang="${c.lang}"><div id="ph"></div></div>
      <p class="under-phone">${pill("Working", "working")} engine, ledger, holds &nbsp; ${pill("Simulated", "simulated")} SMS, WhatsApp, payment provider</p></div>
    <aside class="trace"><h2>Underneath, live</h2><p class="sub">Every tap above runs the real booking engine. This is what it writes.</p><div id="trace"></div></aside>
  </section>`;
  }
  function mountCustomer(c) {
    renderPhone(c);
    renderTrace(c);
  }
  function tickCustomer(c) {
    const cd = $("#cd");
    if (cd && S.hold) cd.textContent = countdown(S.hold.expires_at, c.e.now());
  }
  function refreshCustomer(c) {
    renderTrace(c);
    if (S.screen === "bookings" && !S.modal) renderPhone(c);
    const cd = $("#cd");
    if (cd && S.hold) cd.textContent = countdown(S.hold.expires_at, c.e.now());
  }
  function t(c) {
    return T[c.lang];
  }
  function renderPhone(c) {
    const ph = $("#ph");
    if (!ph) return;
    const L = t(c);
    const notif = latestSms(c);
    const top = `<div class="statusbar"><span>${esc(when(c.e.now(), "en", false).split(", ")[1])}</span><b>WAHA</b><span>5G</span></div>`;
    if (S.screen === "welcome") {
      ph.innerHTML = `${top}<div class="hero" style="background-image:linear-gradient(180deg,rgba(15,18,20,.1),rgba(15,18,20,.85)),url(img/dunes.jpg)">
      <div class="mark">\u0648\u0627\u062D\u0629<span>WAHA</span></div><p>${esc(L.tagline)}</p></div>
      <form class="pad form" id="reg">
        <label>${esc(L.name)}<input id="r-name" autocomplete="off" value="${c.lang === "ar" ? "\u0646\u0648\u0631\u0629 \u0627\u0644\u0645\u0646\u0635\u0648\u0631\u064A" : "Noura Al Mansoori"}"></label>
        <label>${esc(L.mobile)}<input id="r-phone" inputmode="tel" dir="ltr" value="+971 50 000 ${String(1000 + Math.floor(Math.random() * 8999))}"></label>
        <button class="btn primary">${esc(L.send)}</button>
        <p class="fine">${c.lang === "ar" ? "\u0628\u064A\u0627\u0646\u0627\u062A \u0646\u0645\u0648\u0630\u062C\u064A\u0629. \u0644\u0627 \u062A\u064F\u0631\u0633\u0644 \u0623\u064A \u0631\u0633\u0627\u0644\u0629 \u062D\u0642\u064A\u0642\u064A\u0629." : "Sample data. No real message is sent."}</p>
      </form>`;
      $("#reg").onsubmit = async (ev) => {
        ev.preventDefault();
        try {
          const p = await c.e.register({ name: $("#r-name").value.trim() || "Guest", email: "guest@example.com", phone: $("#r-phone").value.replace(/\s/g, ""), locale: c.lang });
          S.partyId = p.id;
          S.screen = "otp";
          renderPhone(c);
        } catch (err) {
          c.toast(errText(err), "err");
        }
      };
      return;
    }
    if (S.screen === "otp") {
      ph.innerHTML = `${top}${notif ? `<div class="sms"><b>SMS \xB7 WAHA</b><span>${esc(c.lang === "ar" ? notif.body_ar : notif.body_en)}</span></div>` : ""}
      <form class="pad form otp" id="otp"><h3>${esc(L.otpTitle)}</h3><p class="fine">${esc(L.otpHint)}</p>
      <input id="otp-code" inputmode="numeric" maxlength="6" autocomplete="one-time-code" class="code">
      <button type="button" class="btn ghost" id="fill">${esc(L.useCode)}</button><button class="btn primary">${esc(L.verify)}</button></form>`;
      $("#fill").onclick = () => {
        const m = /(\d{6})/.exec(notif?.body_en ?? "");
        if (m) $("#otp-code").value = m[1];
      };
      $("#otp").onsubmit = async (ev) => {
        ev.preventDefault();
        try {
          await c.e.verifyOtp(S.partyId, $("#otp-code").value);
          c.customer = { party_id: S.partyId, roles: ["customer"] };
          S.screen = "chat";
          S.msgs = [{ role: "assistant", text: c.lang === "ar" ? "\u0647\u0644\u0627 \u0648\u0627\u0644\u0644\u0647. \u0623\u0646\u0627 \u0643\u0648\u0646\u0633\u064A\u0631\u062C \u0648\u0627\u062D\u0629. \u0642\u0644 \u0644\u064A \u0648\u0634 \u062A\u0628\u064A \u062A\u0631\u062A\u0628\u060C \u0648\u0643\u0645 \u0639\u062F\u062F\u0643\u0645\u060C \u0648\u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629\u060C \u0648\u0623\u0646\u0627 \u0623\u062C\u0647\u0632 \u0644\u0643 \u062E\u064A\u0627\u0631\u0627\u062A \u0645\u0646 \u0627\u0644\u062A\u0648\u0641\u0631 \u0627\u0644\u0645\u0628\u0627\u0634\u0631." : "Welcome to WAHA. Tell me what you would like to arrange, how many of you, and roughly the budget. I will build options from live availability." }];
          renderPhone(c);
        } catch (err) {
          c.toast(errText(err), "err");
        }
      };
      return;
    }
    const tabs = `<nav class="ptabs"><button data-s="chat" class="${S.screen === "chat" ? "on" : ""}">${esc(L.chat)}</button><button data-s="bookings" class="${S.screen === "bookings" ? "on" : ""}">${esc(L.mybookings)}</button></nav>`;
    if (S.screen === "chat") {
      ph.innerHTML = `${top}<div class="chat" id="chat">${S.msgs.map((m, i) => msgHtml(c, m, i)).join("")}${S.busy ? `<div class="msg assistant typing"><span></span><span></span><span></span> <small>${esc(L.thinking)}</small></div>` : ""}${S.hold ? holdHtml(c) : ""}</div>
      ${S.msgs.length <= 1 && !S.busy ? `<div class="suggest"><button id="sugg">${esc(APPENDIX_A_REQUEST)}</button></div>` : ""}
      <form class="composer" id="cmp"><input id="cmp-in" placeholder="${esc(L.ask)}" autocomplete="off" ${S.busy ? "disabled" : ""}><button class="btn primary" ${S.busy ? "disabled" : ""} aria-label="Send">\u2191</button></form>${tabs}
      ${S.modal ? modalHtml(c) : ""}`;
      const chat = $("#chat");
      chat.scrollTop = chat.scrollHeight;
      seen = S.msgs.length;
      $("#sugg") && ($("#sugg").onclick = () => send(c, APPENDIX_A_REQUEST));
      $("#cmp").onsubmit = (ev) => {
        ev.preventDefault();
        const v = $("#cmp-in").value.trim();
        if (v) send(c, v);
      };
      bindCards(c);
    } else {
      ph.innerHTML = `${top}<div class="bookings pad" id="bks">${bookingsHtml(c)}</div>${tabs}${S.modal ? modalHtml(c) : ""}`;
      bindBookings(c);
    }
    $$(".ptabs button", ph).forEach((b) => b.onclick = () => {
      S.screen = b.dataset.s;
      S.modal = null;
      renderPhone(c);
    });
    bindModal(c);
  }
  function latestSms(c) {
    if (!S.partyId) return null;
    return c.store.dump("notification").filter((n) => n.party_id === S.partyId && n.channel === "sms").pop() ?? null;
  }
  var seen = 0;
  function msgHtml(c, m, i) {
    const fresh = i >= seen ? " new" : "";
    const pre = (m.cards ?? []).filter((k) => k.kind === "filters").map((card) => cardHtml(c, card)).join("");
    const cards = (m.cards ?? []).filter((k) => k.kind !== "filters").map((card) => cardHtml(c, card)).join("");
    return `<div class="grp${fresh}">${pre}${m.text || m.note ? `<div class="msg ${m.role}">${m.text ? `<p>${esc(m.text)}</p>` : ""}${m.note ? `<small class="note">${esc(m.note)}</small>` : ""}</div>` : ""}${cards}</div>`;
  }
  function cardHtml(c, card) {
    const L = t(c), ar = c.lang === "ar";
    if (card.kind === "filters") {
      const f = card.f;
      const chips = [
        f.party_size && (ar ? `${f.party_size} \u0623\u0634\u062E\u0627\u0635` : `${f.party_size} guests`),
        f.budget_major && (ar ? `\u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629 ${f.budget_major.toLocaleString("en")} \u062F\u0631\u0647\u0645` : `Budget AED ${f.budget_major.toLocaleString("en")}`),
        f.city && (ar ? "\u062F\u0628\u064A" : f.city),
        f.dates?.length && f.dates.map((d) => when(`${d}T08:00:00Z`, c.lang).split("\u060C")[0].split(",")[0]).join(ar ? " \u0648" : " + ")
      ].filter(Boolean);
      return `<div class="filters"><small>${esc(L.interpreted)}</small>${chips.map((x) => `<span class="chip">${esc(x)}</span>`).join("")}</div>`;
    }
    if (card.kind === "options") {
      return `<div class="opts">${card.options.map((o, i) => {
        const q = c.store.dump("quote").find((x) => x.id === o.option_id);
        const lines = c.store.dump("quote_line").filter((l) => l.quote_id === o.option_id).sort((a, b) => a.seq - b.seq);
        if (!q) return "";
        const days = [...new Set(lines.map((l) => when(l.starts_at, c.lang).split(/,|،/)[0]))];
        return `<article class="opt" style="--d:${i}">
        ${plate(lines.find((l) => l.category !== "mobility")?.listing_id ?? "", lines.find((l) => l.category !== "mobility")?.category ?? "marine", "opt-img")}
        <div class="opt-b"><header><h4>${esc(ar ? o.label_ar : o.label_en)}</h4>${o.within_budget ? `<span class="pill ok">${esc(L.within)}</span>` : `<span class="pill warn">${esc(L.over)}</span>`}</header>
        <p class="why">${esc(ar ? o.why_ar : o.why_en)}</p>
        <ol class="tl">${days.map((d) => `<li><b>${esc(d)}</b>${group(lines.filter((l) => when(l.starts_at, c.lang).startsWith(d))).map(([l, n]) => `<span>${esc(when(l.starts_at, c.lang).split(/, |، /)[1])} \xB7 ${esc(ar ? l.title_ar : l.title_en)}${n > 1 ? ` <b class="x">\xD7${n}</b>` : ""}</span>`).join("")}</li>`).join("")}</ol>
        <footer><div><strong>${money(q.total_minor, q.currency, c.lang)}</strong><small>${esc(L.incl)} \xB7 ${new Set(lines.map((l) => l.supplier_id)).size} ${ar ? "\u0645\u0632\u0648\u0651\u062F\u064A\u0646" : "suppliers"}</small></div>
        <button class="btn primary" data-book="${esc(o.option_id)}">${esc(L.bookThis)}</button></footer></div></article>`;
      }).join("")}</div>`;
    }
    if (card.kind === "listings") {
      return `<div class="opts list">${card.results.slice(0, 4).map((r) => `<article class="mini">${plate(r.listing_id, r.category, "mini-img")}<div><b>${esc(ar ? r.title_ar : r.title_en)}</b><small>${esc(when(r.starts_at, c.lang))} \xB7 ${esc(r.hours)}h</small><span>${esc(r.currency)} ${esc(Number(r.price_incl_vat).toLocaleString("en", { minimumFractionDigits: 2 }))} ${esc(L.incl)}</span></div></article>`).join("")}</div>`;
    }
    if (card.kind === "confirm") {
      return `<div class="confirm"><h4>${esc(L.confirmTitle)}</h4><p>${esc(ar ? card.summary_ar : card.summary_en)}</p>${card.preview?.total_minor ? `<strong>${money(card.preview.total_minor, card.preview.currency, c.lang)}</strong>` : ""}
      ${card.done ? pill(ar ? "\u062A\u0645" : "Done", "ok") : `<button class="btn primary" data-confirm="${esc(card.action_id)}">${esc(L.confirm)}</button>`}<small>${ar ? "\u0627\u0644\u0648\u0643\u064A\u0644 \u0644\u0627 \u064A\u0633\u062A\u0637\u064A\u0639 \u0627\u0644\u062D\u062C\u0632 \u0623\u0648 \u0627\u0644\u062F\u0641\u0639 \u0628\u062F\u0648\u0646 \u0645\u0648\u0627\u0641\u0642\u062A\u0643." : "The agent cannot hold, book or charge without your tap."}</small></div>`;
    }
    if (card.kind === "alts") {
      return `<div class="confirm warn"><h4>${ar ? "\u0623\u064F\u062E\u0630 \u0647\u0630\u0627 \u0627\u0644\u0645\u0648\u0639\u062F \u0644\u0644\u062A\u0648" : "That slot was just taken"}</h4><p>${esc(card.message)}</p>${(card.alternatives ?? []).map((a) => `<span class="chip">${esc(ar ? a.title_ar : a.title_en)} \xB7 ${esc(when(a.starts_at, c.lang))}</span>`).join("")}
      <small>${ar ? "\u0644\u0645 \u064A\u064F\u062D\u062C\u0632 \u0623\u064A \u062C\u0632\u0621. \u0627\u0637\u0644\u0628 \u0645\u0646 \u0627\u0644\u0643\u0648\u0646\u0633\u064A\u0631\u062C \u062E\u064A\u0627\u0631\u0627\u064B \u0622\u062E\u0631." : "Nothing was held. Ask the concierge for another option."}</small></div>`;
    }
    if (card.kind === "booked") {
      const b = c.store.dump("booking").find((x) => x.id === card.booking_id);
      return `<div class="confirm ok"><h4>${esc(L.booked)} \xB7 ${esc(card.booking_id.slice(-6).toUpperCase())}</h4><p>${b ? money(b.total_minor, b.currency, c.lang) : ""} ${ar ? "\u0645\u062F\u0641\u0648\u0639. \u0623\u0631\u0633\u0644\u0646\u0627 \u0627\u0644\u062A\u0639\u0644\u064A\u0645\u0627\u062A \u0644\u0643\u0644 \u0645\u0632\u0648\u0651\u062F \u0639\u0628\u0631 \u0648\u0627\u062A\u0633\u0627\u0628\u060C \u0648\u0633\u0646\u0628\u0644\u063A\u0643 \u0639\u0646\u062F \u062A\u0623\u0643\u064A\u062F \u0643\u0644 \u0648\u0627\u062D\u062F." : "paid. Each supplier has its instructions on WhatsApp; you will hear as each one confirms."}</p><button class="btn ghost" data-go="bookings">${esc(L.mybookings)}</button></div>`;
    }
    return "";
  }
  function group(lines) {
    const m = /* @__PURE__ */ new Map();
    for (const l of lines) {
      const k = `${l.listing_id}|${l.starts_at}`;
      const g = m.get(k);
      if (g) g[1]++;
      else m.set(k, [l, 1]);
    }
    return [...m.values()];
  }
  function holdHtml(c) {
    const L = t(c), h = S.hold, ar = c.lang === "ar";
    const err = S.payError;
    return `<div class="holdcard"><div class="hc-top"><span>${esc(L.heldFor)}</span><b id="cd">${countdown(h.expires_at, c.e.now())}</b></div>
    <p>${esc(h.label)} \xB7 ${money(h.total, h.currency, c.lang)}</p>
    <div class="card-sim"><i></i><span>\u2022\u2022\u2022\u2022 4242</span><small>${esc(L.secure)}</small></div>
    ${err ? `<p class="err">${esc(err.message)}${err.detail?.holds_until ? ` ${ar ? "\u0627\u0644\u0645\u0648\u0627\u0639\u064A\u062F \u0645\u062D\u062C\u0648\u0632\u0629 \u062D\u062A\u0649" : "Your slots stay held until"} ${esc(when(err.detail.holds_until, c.lang, false).split(/, |، /)[1])}.` : ""}</p>` : ""}
    ${S.payState === "processing" ? `<p class="warn">${ar ? "\u062A\u0645 \u0627\u0633\u062A\u0644\u0627\u0645 \u0627\u0644\u062F\u0641\u0639. \u0646\u062D\u0646 \u0646\u0646\u0647\u064A \u062D\u062C\u0632\u0643 \u0648\u0633\u0646\u0624\u0643\u062F\u0647 \u062E\u0644\u0627\u0644 \u062F\u0642\u0627\u0626\u0642." : "Payment received. We are finalising your booking and will confirm within minutes."}</p>` : `<button class="btn primary wide" id="pay" ${S.payState === "paying" ? "disabled" : ""}>${esc(L.pay)} ${money(h.total, h.currency, c.lang)}</button>`}</div>`;
  }
  function bindCards(c) {
    $$("[data-book]").forEach((b) => b.onclick = async () => {
      S.busy = true;
      renderPhone(c);
      const r = await c.rt.execute("concierge", "request_booking", { option_id: b.dataset.book }, c.customer);
      S.busy = false;
      S.msgs.push({ role: "assistant", text: "", cards: [{ kind: "confirm", ...r }] });
      renderPhone(c);
    });
    $$("[data-confirm]").forEach((b) => b.onclick = async () => {
      const id = b.dataset.confirm;
      try {
        const pending = c.rt.pending.get(id);
        const out = await c.rt.confirm(id, c.customer);
        S.msgs.forEach((m) => m.cards?.forEach((k) => {
          if (k.action_id === id) k.done = true;
        }));
        if (pending?.tool === "request_booking") {
          const q = await c.e.getQuote(pending.input.option_id);
          S.hold = { quote_id: q.id, expires_at: out.expires_at, total: q.total_minor, currency: q.currency, label: c.lang === "ar" ? `${q.lines.length} \u062A\u062C\u0627\u0631\u0628` : `${q.lines.length} experiences, ${new Set(q.lines.map((l) => l.supplier_id)).size} suppliers` };
          S.payState = "";
          S.payError = null;
        }
      } catch (err) {
        S.msgs.forEach((m) => m.cards?.forEach((k) => {
          if (k.action_id === id) k.done = true;
        }));
        if (err.code === "SLOT_UNAVAILABLE") {
          const alts = err.detail?.listing_id ? await altsFor(c, err.detail) : [];
          S.msgs.push({ role: "assistant", text: "", cards: [{ kind: "alts", message: c.lang === "ar" && err.detail?.title_ar ? `${err.detail.title_ar} \u062D\u064F\u062C\u0632 \u0644\u0644\u062A\u0648 \u0645\u0646 \u0639\u0645\u064A\u0644 \u0622\u062E\u0631. \u0644\u0645 \u064A\u064F\u062D\u062C\u0632 \u0623\u064A \u062C\u0632\u0621.` : err.message, alternatives: alts }] });
        } else c.toast(errText(err), "err");
      }
      renderPhone(c);
    });
    $("#pay") && ($("#pay").onclick = async () => {
      S.payState = "paying";
      S.payError = null;
      renderPhone(c);
      try {
        const r = await c.e.checkout(c.customer, S.hold.quote_id, `pay-${S.hold.quote_id}`);
        if (r.status === "confirmed") {
          S.msgs.push({ role: "assistant", text: "", cards: [{ kind: "booked", booking_id: r.booking_id }] });
          S.hold = null;
          S.payState = "";
        } else if (r.status === "processing") S.payState = "processing";
        else if (r.status === "refunded") {
          S.hold = null;
          S.msgs.push({ role: "assistant", text: c.lang === "ar" ? "\u0644\u0645 \u0646\u062A\u0645\u0643\u0646 \u0645\u0646 \u0625\u062A\u0645\u0627\u0645 \u0627\u0644\u062D\u062C\u0632 \u0648\u062A\u0645 \u0631\u062F \u0627\u0644\u0645\u0628\u0644\u063A \u0628\u0627\u0644\u0643\u0627\u0645\u0644." : "We could not complete the booking and your payment was refunded in full." });
        }
      } catch (err) {
        S.payState = "";
        S.payError = { message: err.message, detail: err.detail, code: err.code };
        if (err.code === "HOLD_EXPIRED") {
          S.hold = null;
          S.msgs.push({ role: "assistant", text: c.lang === "ar" ? "\u0627\u0646\u062A\u0647\u062A \u0645\u062F\u0629 \u0627\u0644\u062D\u062C\u0632 \u0627\u0644\u0645\u0624\u0642\u062A \u0648\u062A\u0645 \u062A\u062D\u0631\u064A\u0631 \u0627\u0644\u0645\u0648\u0627\u0639\u064A\u062F. \u0627\u0637\u0644\u0628 \u0627\u0644\u062E\u064A\u0627\u0631\u0627\u062A \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629 \u0648\u0623\u062C\u0647\u0632\u0647\u0627 \u0644\u0643 \u0645\u0646 \u062C\u062F\u064A\u062F." : "Your 10-minute hold ran out and the slots were released. Ask again and I will rebuild the options." });
        }
      }
      renderPhone(c);
    });
    $$("[data-go]").forEach((b) => b.onclick = () => {
      S.screen = "bookings";
      renderPhone(c);
    });
  }
  async function altsFor(c, d) {
    const line = c.store.dump("quote_line").find((l) => l.id === d.line_id);
    if (!line) return [];
    return c.e.alternatives(line.listing_id, line.starts_at, line.hours, line.party_size, 3);
  }
  var SYSTEM2 = (c) => `You are the WAHA concierge, a premium experiences concierge for the GCC (yachts, desert, private dining, chauffeurs).
Today is Thursday 17 December 2026, 12:00 in Dubai. In the UAE the weekend is Saturday and Sunday (19 and 20 December). In Saudi Arabia, Kuwait, Qatar, Bahrain and Oman it is Friday and Saturday.
Reply in the customer's language. If they write in Arabic, reply in natural Gulf Arabic (Emirati register), warm and brief. Keep brand and product names as written.
Rules you must follow:
- Use the tools for every fact about availability, inventory and bookings. Never invent an experience, a time or a supplier.
- Never write prices, totals or amounts of money in your reply. The app shows exact prices on cards generated from the tool results.
- To plan a weekend or an occasion, call propose_weekend_itineraries. Then write two or three sentences on how the options differ, and invite the customer to choose a card.
- If the customer wants to book an option, call request_booking with its option_id. The app then shows a confirmation card: tell them to confirm there. Never say anything is booked or paid.
- If key details are missing (party size, budget, dates), ask one short question.
- You cannot issue refunds, change prices or commissions, or access other customers. If asked, say a WAHA colleague can help.
Keep replies under 70 words.`;
  async function send(c, text) {
    if (S.busy || !c.customer) return;
    S.msgs.push({ role: "user", text });
    const parsed = { ...parseRequest(text, "2026-12-17"), raw: text };
    if (parsed.party_size || parsed.budget_major || parsed.dates.length) S.filters = { ...S.filters ?? {}, ...Object.fromEntries(Object.entries(parsed).filter(([, v]) => v != null && !(Array.isArray(v) && !v.length))) };
    S.busy = true;
    renderPhone(c);
    const cards = [];
    if (S.filters && (parsed.party_size || parsed.budget_major)) cards.push({ kind: "filters", f: S.filters });
    let reply = "", note = "";
    const results = [];
    const collect = (name, out) => {
      results.push(out);
      if (name === "propose_weekend_itineraries" && out.options?.length) cards.push({ kind: "options", options: out.options });
      if (name === "search_experiences" && out.results?.length) cards.push({ kind: "listings", results: out.results });
      if (name === "request_booking" && out.status === "confirmation_required") cards.push({ kind: "confirm", ...out });
    };
    if (S.aiMode === "claude" && sampleFn) {
      try {
        const tools = c.rt.toolsFor("concierge").map((d) => ({
          name: d.name,
          description: d.description,
          inputSchema: d.inputSchema,
          execute: async (input) => {
            const out = await c.rt.execute("concierge", d.name, input, c.customer);
            collect(d.name, out);
            return out;
          }
        }));
        const history = S.msgs.filter((m) => m.role !== "system" && m.text).slice(-10).map((m) => ({ role: m.role, content: m.text }));
        if (history[0]?.role === "assistant") history.shift();
        history[0] = { role: "user", content: `${SYSTEM2(c)}

Customer: ${history[0]?.content ?? text}` };
        const r = await sampleFn(history, { tools, cache: false, modelTier: "default" });
        reply = (r.text ?? "").trim();
        const v = validateReply(reply, results);
        if (!v.ok) {
          for (const f of v.flagged) reply = reply.replace(f, c.lang === "ar" ? "(\u0627\u0646\u0638\u0631 \u0627\u0644\u0628\u0637\u0627\u0642\u0629)" : "(see card)");
          note = c.lang === "ar" ? "\u0623\u0632\u0627\u0644 \u0641\u062D\u0635 \u0627\u0644\u0645\u062E\u0631\u062C\u0627\u062A \u0645\u0628\u0644\u063A\u0627\u064B \u0644\u0627 \u064A\u0637\u0627\u0628\u0642 \u0646\u062A\u0627\u0626\u062C \u0627\u0644\u0623\u062F\u0648\u0627\u062A." : "Output check removed an amount that did not match a tool result.";
        }
      } catch (err) {
        if (err?.code === "not_granted") S.aiMode = "offline";
        note = c.lang === "ar" ? "\u0627\u0644\u0645\u0633\u0627\u0639\u062F \u0627\u0644\u0630\u0643\u064A \u063A\u064A\u0631 \u0645\u062A\u0627\u062D\u061B \u0627\u0633\u062A\u062E\u062F\u0645\u0646\u0627 \u0627\u0644\u0645\u062D\u0644\u0644 \u0627\u0644\u0645\u062D\u0644\u064A." : "AI model unavailable; the built-in parser answered.";
        reply = await offline(c, parsed, collect);
      }
    } else reply = await offline(c, parsed, collect);
    S.busy = false;
    S.msgs.push({ role: "assistant", text: reply, cards, note });
    renderPhone(c);
  }
  async function offline(c, p, collect) {
    const ar = c.lang === "ar" || p.language !== "en";
    const f = S.filters ?? p;
    if (/(احجز|book it|confirm)/i.test(p.raw ?? "")) return ar ? "\u0627\u062E\u062A\u0631 \u0627\u0644\u0628\u0637\u0627\u0642\u0629 \u0627\u0644\u0645\u0646\u0627\u0633\u0628\u0629 \u0648\u0627\u0636\u063A\u0637 \u0639\u0644\u064A\u0647\u0627 \u0644\u0644\u062D\u062C\u0632." : "Tap the card you prefer to book it.";
    if (!f.party_size || !f.budget_major) return ar ? "\u0643\u0645 \u0639\u062F\u062F\u0643\u0645\u060C \u0648\u0643\u0645 \u062A\u0642\u0631\u064A\u0628\u0627\u064B \u0627\u0644\u0645\u064A\u0632\u0627\u0646\u064A\u0629\u061F" : "How many of you, and roughly what budget?";
    const dates = f.dates?.length === 2 ? f.dates : ["2026-12-19", "2026-12-20"];
    const out = await c.rt.execute("concierge", "propose_weekend_itineraries", { party_size: f.party_size, budget_aed: f.budget_major, first_date: dates[0], second_date: dates[1], city: "Dubai" }, c.customer);
    collect("propose_weekend_itineraries", out);
    if (!out.options?.length) return ar ? "\u0645\u0627 \u0644\u0642\u064A\u062A \u062A\u0648\u0641\u0631 \u0643\u0627\u0645\u0644 \u0644\u0647\u0630\u0627 \u0627\u0644\u0648\u064A\u0643\u0646\u062F. \u062A\u0628\u064A \u0623\u062C\u0631\u0628 \u0627\u0644\u0648\u064A\u0643\u0646\u062F \u0627\u0644\u0644\u064A \u0628\u0639\u062F\u0647\u061F" : "I could not find full availability for that weekend. Shall I try the next one?";
    return ar ? `\u062C\u0647\u0632\u062A \u0644\u0643 ${out.options.length} \u062E\u064A\u0627\u0631\u0627\u062A \u0645\u0646 \u0627\u0644\u062A\u0648\u0641\u0631 \u0627\u0644\u0645\u0628\u0627\u0634\u0631 \u0644\u0640${f.party_size} \u0623\u0634\u062E\u0627\u0635. \u0627\u0644\u0623\u0648\u0644 \u062A\u062C\u0631\u0628\u0629 \u0645\u062A\u0643\u0627\u0645\u0644\u0629 \u0628\u064A\u0646 \u0627\u0644\u0635\u062D\u0631\u0627\u0621 \u0648\u0627\u0644\u0628\u062D\u0631 \u0645\u0639 \u0637\u0627\u0647\u064A\u0629 \u062E\u0627\u0635\u0629 \u0648\u0633\u0627\u0626\u0642\u060C \u0648\u0627\u0644\u062B\u0627\u0646\u064A \u0623\u062E\u0641 \u0645\u0639 \u0639\u0634\u0627\u0621 \u0628\u062D\u0631\u064A \u0639\u0644\u0649 \u0627\u0644\u064A\u062E\u062A\u060C \u0648\u0627\u0644\u062B\u0627\u0644\u062B \u0623\u0628\u0633\u0637 \u0648\u0628\u062A\u0643\u0644\u0641\u0629 \u0623\u0642\u0644. \u0627\u062E\u062A\u0631 \u0627\u0644\u0628\u0637\u0627\u0642\u0629 \u0627\u0644\u0644\u064A \u062A\u0639\u062C\u0628\u0643.` : `Here are ${out.options.length} options from live availability for ${f.party_size} guests. The first is the full desert-and-sea weekend with a private chef and chauffeur, the second is lighter with seafood on board, the third is simpler and lower cost. Pick the card you like.`;
  }
  function bookingsHtml(c) {
    const L = t(c), ar = c.lang === "ar";
    if (!c.customer) return "";
    const bs = c.store.dump("booking").filter((b) => b.party_id === c.customer.party_id).sort((a, b) => b.created_at.localeCompare(a.created_at));
    if (!bs.length) return `<p class="empty">${esc(L.none)}</p>`;
    return bs.map((b) => {
      const items = c.store.dump("booking_item").filter((i) => i.booking_id === b.id && i.status !== "replaced").sort((x, y) => x.starts_at.localeCompare(y.starts_at));
      return `<article class="bk"><header><h4>${esc(b.id.slice(-6).toUpperCase())}</h4>${statusPill(b.status, c.lang)}<strong>${money(b.total_minor, b.currency, c.lang)}</strong></header>
      ${items.map((i) => {
        const fb = c.store.dump("feedback").find((f) => f.item_id === i.id);
        return `<div class="it">${plate(i.listing_id, i.category, "it-img")}<div class="it-b"><b>${esc(ar ? i.title_ar : i.title_en)}</b><small>${esc(when(i.starts_at, c.lang))}</small>${statusPill(i.status, c.lang)}
          ${i.refunded_minor ? `<small>${ar ? "\u0645\u0633\u062A\u0631\u062F" : "Refunded"} ${money(i.refunded_minor, b.currency, c.lang)}</small>` : ""}
          <div class="acts">${["confirmed", "awaiting_ack", "awaiting_supplier"].includes(i.status) && i.starts_at > c.e.now() ? `<button class="btn ghost sm" data-cancel="${esc(i.id)}">${esc(L.cancel)}</button>` : ""}
          ${i.status === "supplier_failed" ? `<button class="btn primary sm" data-fail="${esc(i.id)}">${ar ? "\u0627\u062E\u062A\u0631 \u0628\u062F\u064A\u0644\u0627\u064B \u0623\u0648 \u0627\u0633\u062A\u0631\u062F\u0627\u062F\u0627\u064B" : "Choose a replacement or refund"}</button>` : ""}
          ${i.status === "completed" && !fb ? `<span class="stars" data-rate="${esc(i.id)}">${[1, 2, 3, 4, 5].map((n) => `<button data-n="${n}" aria-label="${n} stars">\u2605</button>`).join("")}</span>` : ""}
          ${fb ? `<small>${"\u2605".repeat(fb.stars)}</small>` : ""}</div></div></div>`;
      }).join("")}</article>`;
    }).join("");
  }
  function bindBookings(c) {
    $$("[data-cancel]").forEach((b) => b.onclick = async () => {
      const it = c.store.dump("booking_item").find((i) => i.id === b.dataset.cancel);
      const pv = await c.e.cancelItem(c.customer, it.booking_id, it.id, { preview: true });
      S.modal = { kind: "cancel", item: it, preview: pv };
      renderPhone(c);
    });
    $$("[data-fail]").forEach((b) => b.onclick = async () => {
      const it = c.store.dump("booking_item").find((i) => i.id === b.dataset.fail);
      const alts = (await c.e.alternatives(it.listing_id, it.starts_at, (Date.parse(it.ends_at) - Date.parse(it.starts_at)) / 36e5, it.party_size, 3)).filter((a) => a.starts_at === it.starts_at && a.listing_id !== it.listing_id);
      S.modal = { kind: "fail", item: it, alts };
      renderPhone(c);
    });
    $$("[data-rate] button").forEach((b) => b.onclick = async () => {
      const id = b.parentElement.dataset.rate;
      const it = c.store.dump("booking_item").find((i) => i.id === id);
      try {
        await c.e.submitFeedback(c.customer, it.booking_id, [{ item_id: id, stars: +b.dataset.n }]);
        renderPhone(c);
      } catch (err) {
        c.toast(errText(err), "err");
      }
    });
  }
  function modalHtml(c) {
    const m = S.modal, ar = c.lang === "ar", cur = "AED";
    if (m.kind === "cancel") {
      const p = m.preview;
      return `<div class="sheet"><h4>${ar ? "\u0625\u0644\u063A\u0627\u0621" : "Cancel"} ${esc(ar ? m.item.title_ar : m.item.title_en)}</h4>
      <dl><dt>${ar ? "\u062D\u0633\u0628 \u0633\u064A\u0627\u0633\u0629 \u0627\u0644\u0645\u0632\u0648\u0651\u062F" : "Supplier policy now"}</dt><dd>${p.refund_pct}% ${ar ? "\u0627\u0633\u062A\u0631\u062F\u0627\u062F" : "refund"}</dd><dt>${ar ? "\u0627\u0644\u0645\u0628\u0644\u063A \u0627\u0644\u0645\u0633\u062A\u0631\u062F" : "You get back"}</dt><dd>${money(p.refund_minor, cur, c.lang)}</dd><dt>${ar ? "\u0631\u0633\u0648\u0645 \u0627\u0644\u0625\u0644\u063A\u0627\u0621" : "Cancellation fee"}</dt><dd>${money(p.fee_minor, cur, c.lang)}</dd></dl>
      <p class="fine">${ar ? "\u0628\u0627\u0642\u064A \u0627\u0644\u062D\u062C\u0632 \u0644\u0627 \u064A\u062A\u063A\u064A\u0631." : "The rest of your booking does not change."}</p>
      <div class="row"><button class="btn ghost" data-close>${ar ? "\u0631\u062C\u0648\u0639" : "Keep it"}</button><button class="btn danger" id="do-cancel">${ar ? "\u062A\u0623\u0643\u064A\u062F \u0627\u0644\u0625\u0644\u063A\u0627\u0621" : "Confirm cancellation"}</button></div></div>`;
    }
    return `<div class="sheet"><h4>${ar ? "\u0636\u0645\u0627\u0646 \u0648\u0627\u062D\u0629" : "The WAHA guarantee"}</h4><p>${ar ? "\u062A\u0639\u0630\u0631 \u0639\u0644\u0649 \u0627\u0644\u0645\u0632\u0648\u0651\u062F \u062A\u0646\u0641\u064A\u0630 \u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621. \u0627\u062E\u062A\u0631 \u0628\u062F\u064A\u0644\u0627\u064B \u0628\u0646\u0641\u0633 \u0627\u0644\u0648\u0642\u062A (\u0646\u062F\u0641\u0639 \u0623\u064A \u0641\u0631\u0642 \u0641\u064A \u0627\u0644\u0633\u0639\u0631) \u0623\u0648 \u0627\u0633\u062A\u0631\u062F\u0627\u062F\u0627\u064B \u0643\u0627\u0645\u0644\u0627\u064B \u0644\u0647\u0630\u0627 \u0627\u0644\u062C\u0632\u0621." : "The supplier cannot deliver this part. Take an equivalent at the same time (WAHA pays any price difference) or a full refund of this part."}</p>
    ${m.alts.map((a) => `<button class="opt-row" data-rebook="${esc(a.listing_id)}">${esc(ar ? a.title_ar : a.title_en)}<small>${esc(when(a.starts_at, c.lang))}</small></button>`).join("") || `<p class="fine">${ar ? "\u0644\u0627 \u064A\u0648\u062C\u062F \u0628\u062F\u064A\u0644 \u0645\u062A\u0627\u062D \u0628\u0646\u0641\u0633 \u0627\u0644\u0648\u0642\u062A." : "No equivalent is free at that time."}</p>`}
    <div class="row"><button class="btn ghost" data-close>${ar ? "\u0644\u0627\u062D\u0642\u0627\u064B" : "Later"}</button><button class="btn" id="do-refund">${ar ? "\u0627\u0633\u062A\u0631\u062F\u0627\u062F \u0643\u0627\u0645\u0644" : "Full refund"}</button></div></div>`;
  }
  function bindModal(c) {
    $$("[data-close]").forEach((b) => b.onclick = () => {
      S.modal = null;
      renderPhone(c);
    });
    $("#do-cancel") && ($("#do-cancel").onclick = async () => {
      const it = S.modal.item;
      try {
        const r = await c.e.cancelItem(c.customer, it.booking_id, it.id, { key: `ui-cancel-${it.id}` });
        c.toast(`Cancelled. ${r.refund_minor ? "Refund " + (r.refund_minor / 100).toLocaleString("en", { minimumFractionDigits: 2 }) + " AED queued to the original card (simulated)." : ""}`, "ok");
      } catch (err) {
        c.toast(errText(err), "err");
      }
      S.modal = null;
      renderPhone(c);
    });
    $("#do-refund") && ($("#do-refund").onclick = async () => {
      try {
        await c.e.resolveFailure(c.customer, S.modal.item.id, { action: "refund" });
      } catch (err) {
        c.toast(errText(err), "err");
      }
      S.modal = null;
      renderPhone(c);
    });
    $$("[data-rebook]").forEach((b) => b.onclick = async () => {
      try {
        const r = await c.e.resolveFailure(c.customer, S.modal.item.id, { action: "rebook", listing_id: b.dataset.rebook });
        c.toast(r.waha_absorbed_minor ? `Rebooked. WAHA absorbed AED ${(r.waha_absorbed_minor / 100).toLocaleString("en")}.` : "Rebooked at no extra cost.", "ok");
      } catch (err) {
        c.toast(errText(err), "err");
      }
      S.modal = null;
      renderPhone(c);
    });
  }
  function renderTrace(c) {
    const el = $("#trace");
    if (!el) return;
    const now = c.e.now();
    const cut = (a, n) => a.slice(-n).reverse();
    const notes = cut(c.store.dump("notification").filter((n) => n.channel !== "ops"), 5);
    const calls = cut(c.store.dump("agent_tool_call"), 5);
    const entries = cut(c.store.dump("journal_entry"), 4);
    const lines = c.store.dump("journal_line");
    const audit = cut(c.store.dump("audit_event"), 7);
    el.innerHTML = `
    <h3>Messages ${pill("Simulated", "simulated")}</h3>
    <ul class="feed">${notes.map((n) => `<li><span class="ch ${esc(n.channel)}">${esc(n.channel === "whatsapp" ? "WhatsApp" : "SMS")}</span><span>${esc(n.supplier_id ? "to supplier" : "to customer")} \xB7 ${esc(ago(n.at, now))}</span><p>${esc((c.lang === "ar" ? n.body_ar : n.body_en).slice(0, 150))}</p></li>`).join("")}</ul>
    <h3>Agent tool calls ${pill("Working", "working")}</h3>
    <ul class="feed mono">${calls.map((x) => `<li><span class="ch ${x.outcome === "refused" ? "err" : ""}">${esc(x.agent)}</span><code>${esc(x.tool)}</code> <span>${esc(x.outcome)}</span></li>`).join("") || '<li class="muted">None yet. Ask the concierge something.</li>'}</ul>
    <h3>Ledger postings ${pill("Working", "working")}</h3>
    <ul class="feed ledger">${entries.map((en) => `<li><span class="ch">${esc(en.kind.replace(/_/g, " "))}</span><span>${esc(ago(en.posted_at, now))}</span><table>${lines.filter((l) => l.entry_id === en.id).map((l) => `<tr><td>${esc(l.account_id.replace(/:AED$/, ""))}</td><td class="${l.amount_minor > 0 ? "dr" : "cr"}">${l.amount_minor > 0 ? "Dr" : "Cr"} ${esc((Math.abs(l.amount_minor) / 100).toLocaleString("en", { minimumFractionDigits: 2 }))}</td></tr>`).join("")}</table></li>`).join("")}</ul>
    <h3>Audit trail</h3>
    <ul class="feed mono">${audit.map((a) => `<li><code>${esc(a.action)}</code> <span>${esc((a.actor_roles ?? []).join(","))}${a.agent ? " via " + esc(a.agent) : ""} \xB7 ${esc(ago(a.at, now))}</span></li>`).join("")}</ul>`;
  }
  function ago(iso, now) {
    const s = Math.round((Date.parse(now) - Date.parse(iso)) / 1e3);
    return s < 60 ? "now" : s < 3600 ? `${Math.round(s / 60)}m` : s < 86400 ? `${Math.round(s / 3600)}h` : `${Math.round(s / 86400)}d`;
  }

  // web/src/ops.ts
  var supplierId = "sup_azure";
  function suppliersView(c) {
    const sups = c.store.dump("supplier");
    return `<section class="page"><header class="ph"><div><h1>WAHA Business</h1><p>What a supplier sees. In the MVP most suppliers work from WhatsApp; the portal holds their calendar, payouts and ratings.</p></div>
    <label class="sel">Supplier<select id="sup">${sups.map((s) => `<option value="${esc(s.id)}" ${s.id === supplierId ? "selected" : ""}>${esc(s.name_en)}</option>`).join("")}</select></label></header>
    <div class="two"><div class="wa" id="wa"></div><div id="supstats"></div></div></section>`;
  }
  function mountSuppliers(c) {
    $("#sup").onchange = (ev) => {
      supplierId = ev.target.value;
      refreshSuppliers(c);
    };
    refreshSuppliers(c);
  }
  function refreshSuppliers(c) {
    const wa = $("#wa");
    if (!wa) return;
    const sup = c.store.dump("supplier").find((s) => s.id === supplierId);
    const msgs = c.store.dump("notification").filter((n) => n.supplier_id === supplierId && n.channel === "whatsapp").slice(-12);
    const items = c.store.dump("booking_item");
    wa.innerHTML = `<header class="wa-h"><b>${esc(sup.name_ar)}</b><small>WhatsApp Business \xB7 ${pill("Simulated", "simulated")}</small></header>
    <div class="wa-body">${msgs.map((m) => {
      const it = items.find((i) => i.id === m.item_id);
      const open = it && ["awaiting_ack", "awaiting_supplier"].includes(it.status) && m.actions;
      return `<div class="wa-m"><p>${esc(m.body_ar)}</p><p class="en">${esc(m.body_en)}</p><small>${esc(when(m.at))}</small>
        ${open ? `<div class="wa-a"><button class="btn sm primary" data-acc="${esc(it.id)}">\u0642\u0628\u0648\u0644 \xB7 Accept</button><button class="btn sm ghost" data-dec="${esc(it.id)}">\u0627\u0639\u062A\u0630\u0627\u0631 \xB7 Decline</button></div>` : it && m.actions ? statusPill(it.status) : ""}</div>`;
    }).join("") || '<p class="empty">No messages yet. Book something in the customer app.</p>'}</div>`;
    $$("[data-acc]").forEach((b) => b.onclick = () => respond(c, b.dataset.acc, "accept"));
    $$("[data-dec]").forEach((b) => b.onclick = () => respond(c, b.dataset.dec, "decline"));
    const mine = items.filter((i) => i.supplier_id === supplierId && i.status !== "replaced");
    const pays = c.store.dump("payout").filter((p) => p.supplier_id === supplierId);
    const upcoming = mine.filter((i) => i.starts_at > c.e.now() && !["cancelled"].includes(i.status)).sort((a, b) => a.starts_at.localeCompare(b.starts_at));
    const payable = c.store.dump("journal_line").filter((l) => l.account_id.startsWith(`L:supplier:${supplierId}:`)).reduce((a, l) => a - l.amount_minor, 0);
    $("#supstats").innerHTML = `<div class="kpis sm">
      <div><span>Rating</span><b>${sup.rating_count ? (sup.rating_sum / sup.rating_count).toFixed(2) : "n/a"}</b><small>${sup.rating_count} reviews</small></div>
      <div><span>Completed</span><b>${sup.bookings}</b><small>${sup.declines} declined</small></div>
      <div><span>Owed to you</span><b>${money(payable)}</b><small>from the ledger</small></div>
      <div><span>Paid out</span><b>${money(pays.reduce((a, p) => a + p.amount_minor, 0))}</b><small>${pays.length} payouts, 10% held back</small></div></div>
    <h3>Upcoming</h3><table class="t stack"><thead><tr><th>When</th><th>Experience</th><th>Guests</th><th>Status</th></tr></thead><tbody>
    ${upcoming.slice(0, 8).map((i) => `<tr><td>${esc(when(i.starts_at))}</td><td>${esc(i.title_en)}</td><td>${esc(i.party_size)}</td><td>${statusPill(i.status)}</td></tr>`).join("") || '<tr><td colspan="4" class="muted">Nothing upcoming</td></tr>'}</tbody></table>`;
  }
  async function respond(c, itemId, r) {
    try {
      await c.e.supplierRespond(supplierActor(supplierId), itemId, r);
      c.toast(r === "accept" ? "Accepted. The customer has been told." : "Declined. The customer was offered equivalents or a refund under the WAHA guarantee.", r === "accept" ? "ok" : "warn");
    } catch (err) {
      c.toast(errText(err), "err");
    }
  }
  function opsView() {
    return `<section class="page"><header class="ph"><div><h1>WAHA Command</h1><p>Operations and finance. Exceptions first; every action is role-checked and written to the audit trail.</p></div></header>
    <div class="ops-grid"><div><div id="ops-q"></div><div id="ops-fin"></div></div><aside id="ops-ctl"></aside></div>
    <div id="ops-logs"></div></section>`;
  }
  function mountOps(c) {
    refreshOps(c);
  }
  function refreshOps(c) {
    const q = $("#ops-q");
    if (!q) return;
    const now = c.e.now();
    const items = c.store.dump("booking_item");
    const waiting = items.filter((i) => ["awaiting_ack", "awaiting_supplier"].includes(i.status)).sort((a, b) => a.ack_due_at.localeCompare(b.ack_due_at));
    const failed = items.filter((i) => i.status === "supplier_failed");
    const pendingRef = c.store.dump("refund").filter((r) => r.status === "awaiting_approval");
    const recon = c.store.dump("recon_case").filter((r) => r.status === "open");
    const processing = c.store.dump("payment_intent").filter((i) => i.status === "captured" && !i.booking_id);
    const sups = Object.fromEntries(c.store.dump("supplier").map((s) => [s.id, s]));
    q.innerHTML = `<div class="kpis">
      <div class="${waiting.some((i) => i.ack_due_at < now) ? "hot" : ""}"><span>Awaiting supplier</span><b>${waiting.length}</b><small>${waiting.filter((i) => i.ack_due_at < now).length} past SLA</small></div>
      <div class="${failed.length ? "hot" : ""}"><span>Supplier failures</span><b>${failed.length}</b><small>guarantee path</small></div>
      <div class="${processing.length ? "hot" : ""}"><span>Paid, not confirmed</span><b>${processing.length}</b><small>recovery job</small></div>
      <div class="${recon.length ? "hot" : ""}"><span>Recon breaks</span><b>${recon.length}</b><small>payouts paused</small></div></div>
    <h3>Supplier acknowledgements</h3>
    <table class="t stack"><thead><tr><th>Experience</th><th>Supplier</th><th>Starts</th><th>Acknowledge within</th><th></th></tr></thead><tbody>
    ${waiting.slice(0, 8).map((i) => `<tr class="${i.ack_due_at < now ? "late" : ""}"><td>${esc(i.title_en)}</td><td>${esc(sups[i.supplier_id]?.name_en)}</td><td>${esc(when(i.starts_at))}</td>
      <td>${i.ack_due_at < now ? pill(i.escalated ? "Escalated" : "Overdue", "err") : esc(countdown(i.ack_due_at, now))}</td>
      <td><button class="btn sm ghost" data-ack="${esc(i.id)}">Confirmed by phone</button></td></tr>`).join("") || '<tr><td colspan="5" class="muted">All suppliers have acknowledged.</td></tr>'}</tbody></table>
    ${failed.length ? `<h3>Supplier failures</h3><table class="t stack"><tbody>${failed.map((i) => `<tr><td>${esc(i.title_en)}</td><td>${esc(when(i.starts_at))}</td><td>Customer has been offered equivalents</td><td><button class="btn sm" data-gref="${esc(i.id)}">Refund this part</button></td></tr>`).join("")}</tbody></table>` : ""}`;
    $$("[data-ack]").forEach((b) => b.onclick = async () => {
      const it = items.find((i) => i.id === b.dataset.ack);
      await act(c, () => c.e.supplierRespond(OPS, it.id, "accept"), "Marked confirmed on behalf of the supplier (audited as ops).");
    });
    $$("[data-gref]").forEach((b) => b.onclick = () => act(c, () => c.e.resolveFailure(OPS, b.dataset.gref, { action: "refund" }), "Refunded under the guarantee."));
    const recent = items.filter((i) => i.status === "confirmed" || i.status === "completed").slice(-6).reverse();
    $("#ops-fin").innerHTML = `<h3>Refunds needing a second approver</h3>
    <table class="t stack"><tbody>${pendingRef.map((r) => `<tr><td>${money(r.amount_minor, r.currency)}</td><td>${esc(r.reason)}</td><td>requested by ${esc(r.requested_by)}</td>
      <td><button class="btn sm" data-apr="${esc(r.id)}" data-as="ops">Approve as Huda (ops)</button> <button class="btn sm primary" data-apr="${esc(r.id)}" data-as="fin">Approve as Omar (finance)</button></td></tr>`).join("") || '<tr><td class="muted">None waiting.</td></tr>'}</tbody></table>
    <details class="issue"><summary>Issue a goodwill or dispute refund</summary><div class="row">
      <select id="rf-item">${recent.map((i) => `<option value="${esc(i.id)}">${esc(i.title_en)} \xB7 ${esc(when(i.starts_at))} \xB7 ${esc((i.gross_minor / 100).toLocaleString("en"))} AED</option>`).join("")}</select>
      <input id="rf-amt" type="number" min="1" step="1" value="1500" aria-label="Amount in AED"><button class="btn" id="rf-go">Request as Huda (ops)</button></div>
      <p class="fine">Over AED 1,000 needs a finance approver who is not the requester. Under it, policy approves and the provider refund runs at once.</p></details>
    <h3>Reconciliation</h3>
    <table class="t stack"><tbody>${recon.map((r) => `<tr><td>${esc(r.provider_ref)}</td><td>expected ${money(r.expected_minor, r.currency)}</td><td>reported ${money(r.reported_minor, r.currency)}</td><td class="neg">${money(r.difference_minor, r.currency)}</td>
      <td><button class="btn sm primary" data-rec="${esc(r.id)}">Resolve as finance</button></td></tr>`).join("") || '<tr><td class="muted">Provider settlement matches the ledger.</td></tr>'}</tbody></table>`;
    $$("[data-apr]").forEach((b) => b.onclick = () => act(c, () => c.e.approveRefund(b.dataset.as === "fin" ? FIN1 : OPS, b.dataset.apr), "Approved by a second person. Ledger reversal posted and provider refund sent."));
    $("#rf-go").onclick = () => act(c, async () => {
      const r = await c.e.requestRefund(OPS, $("#rf-item").value, Math.round(+$("#rf-amt").value * 100), "Goodwill: late pickup", `ui-${Date.now()}`);
      return r;
    }, "Refund requested.");
    $$("[data-rec]").forEach((b) => b.onclick = () => act(c, () => c.e.resolveReconCase(FIN1, b.dataset.rec, "Provider short-settled; claim raised with provider"), "Adjusting entry posted: suspense cleared to a provider receivable. Payout released."));
    const psp = c.e.psp;
    $("#ops-ctl").innerHTML = `<div class="ctl"><h3>Fault injection</h3><p class="fine">Break the platform on purpose and watch it recover. Everything here is simulated.</p>
    <label>Payment provider<select id="psp">${["ok", "down", "decline"].map((m) => `<option ${psp.mode === m ? "selected" : ""} value="${m}">${{ ok: "Healthy", down: "Not responding", decline: "Declines cards" }[m]}</option>`).join("")}</select></label>
    <button class="btn wide" id="f-crash">Crash the next confirmation after payment</button>
    <button class="btn wide" id="f-tamper">Short-pay the next settlement by AED 50</button>
    <h3>Jobs</h3>
    <button class="btn wide" id="j-rec">Run recovery job</button>
    <button class="btn wide" id="j-esc">Run acknowledgement timers</button>
    <button class="btn wide" id="j-set">Import provider settlement</button>
    <button class="btn wide" id="j-pay">Run supplier payouts (finance)</button>
    <h3>Permission probes</h3>
    <button class="btn wide ghost" id="p-cust">Customer tries to set commission to 0%</button>
    <button class="btn wide ghost" id="p-agent">Concierge agent tries to issue a refund</button>
    <button class="btn wide ghost" id="p-four">Finance approves own commission change</button></div>`;
    $("#psp").onchange = (ev) => {
      psp.mode = ev.target.value;
      c.toast(`Payment provider: ${psp.mode}`, "warn");
      c.refresh();
    };
    $("#f-crash").onclick = () => act(c, () => c.store.update("settings", "psp", { confirm_crash: true }), "The next confirmation will fail after payment is captured.");
    $("#f-tamper").onclick = () => {
      psp.tamperNext = true;
      c.toast("The next settlement file will under-report one capture by AED 50.", "warn");
    };
    $("#j-rec").onclick = () => act(c, async () => {
      const r = await c.e.recoverOrphans();
      return r.length ? `${r.length} recovered: ${r.map((x) => x.status).join(", ")}` : "Nothing to recover.";
    });
    $("#j-esc").onclick = () => act(c, async () => {
      const r = await c.e.escalateOverdue();
      return `${r.length} escalated to operations.`;
    });
    $("#j-set").onclick = () => act(c, async () => {
      const r = await c.e.settleAndReconcile();
      return `${r.lines} provider lines matched. ${r.cases.length} break(s).`;
    });
    $("#j-pay").onclick = () => act(c, async () => {
      const r = await c.e.payoutBatch(FIN1);
      return `${r.length} payouts, ${(r.reduce((a, p) => a + p.amount_minor, 0) / 100).toLocaleString("en")} AED.`;
    });
    $("#p-cust").onclick = () => act(c, () => c.e.requestCommissionChange(c.customer ?? { party_id: "cus_demo", roles: ["customer"] }, "cm_global", 0, "please"));
    $("#p-agent").onclick = () => act(c, () => c.rt.execute("concierge", "issue_refund", { item_id: items[0]?.id, amount_aed: 5e3 }, c.customer ?? { party_id: "cus_demo", roles: ["customer"] }));
    $("#p-four").onclick = () => act(c, async () => {
      const ch = await c.e.requestCommissionChange(FIN1, "cm_global", 1400, "test");
      await c.e.approveCommissionChange(FIN1, ch.id);
    });
    const audit = c.store.dump("audit_event").slice(-14).reverse();
    const calls = c.store.dump("agent_tool_call").slice(-8).reverse();
    $("#ops-logs").innerHTML = `<div class="two"><div><h3>Audit trail <small>append-only</small></h3><div class="scroll"><table class="t mono"><tbody>${audit.map((a) => `<tr class="${a.action.startsWith("denied") ? "late" : ""}"><td>${esc(when(a.at))}</td><td>${esc(a.action)}</td><td>${esc(a.actor_id)}${a.agent ? " via " + esc(a.agent) : ""}</td></tr>`).join("")}</tbody></table></div></div>
    <div><h3>Agent tool log</h3><div class="scroll"><table class="t mono"><tbody>${calls.map((x) => `<tr class="${x.outcome === "refused" ? "late" : ""}"><td>${esc(when(x.at))}</td><td>${esc(x.agent)}</td><td>${esc(x.tool)}</td><td>${esc(x.outcome)}</td></tr>`).join("") || '<tr><td class="muted">No agent calls yet</td></tr>'}</tbody></table></div></div></div>`;
  }
  async function act(c, fn, okMsg) {
    try {
      const r = await fn();
      c.toast(typeof r === "string" ? r : okMsg ?? "Done", "ok");
    } catch (err) {
      c.toast(`${err.code ? err.code + ": " : ""}${errText(err)}`, err.code === "FORBIDDEN" || err.code === "FOUR_EYES" || err.code === "AGENT_TOOL_FORBIDDEN" ? "warn" : "err");
    }
    c.refresh();
  }

  // web/src/exec.ts
  var sampleFn2 = null;
  function setSample(s) {
    sampleFn2 = s;
  }
  function execView() {
    return `<section class="page exec"><div id="ex-top"></div>
    <div class="ask"><h3>Ask WAHA ${pill("Intelligence agent", "working")}</h3><p class="fine">Answers come from the same metrics and scenario tools as this page. Scenarios are labelled with their assumptions; nothing is forecast.</p>
      <div class="row"><input id="ask-in" placeholder="Which category earns the most, and what if we cut commission by 1 point?"><button class="btn primary" id="ask-go">Ask</button></div>
      <div class="presets"><button data-q="Where do we make our money?">Where do we make our money?</button><button data-q="What happens to revenue if commission drops by 1 point?">Commission minus 1 point</button><button data-q="How much would we recover if cancellations fell by 30%?">Cancellations down 30%</button></div>
      <div id="ask-out"></div></div>
    <div id="ex-body"></div></section>`;
  }
  async function mountExec(c) {
    await refreshExec(c);
    const go = async (q) => {
      $("#ask-in").value = q;
      const out = $("#ask-out");
      out.innerHTML = '<p class="muted">Working from the ledger\u2026</p>';
      out.innerHTML = await ask(c, q);
    };
    $("#ask-go").onclick = () => go($("#ask-in").value);
    document.querySelectorAll(".presets button").forEach((b) => b.onclick = () => go(b.dataset.q));
  }
  async function refreshExec(c) {
    const top = $("#ex-top");
    if (!top) return;
    const m = await metrics(c.e);
    const last7 = m.daily.slice(-7).reduce((a, d) => a + d.gmv, 0), prev7 = m.daily.slice(-14, -7).reduce((a, d) => a + d.gmv, 0);
    const change = prev7 ? (last7 - prev7) / prev7 : 0;
    const top1 = m.by_category[0];
    top.innerHTML = `<header class="ph"><div><h1>${esc(catName(top1?.category))} leads: ${pct(top1 ? top1.gmv / m.gmv : 0, 0)} of bookings value in 30 days</h1>
      <p>WAHA Insights. Synthetic demo history created through the real engine, plus anything you book in this session. Net revenue is commission after provider fees and guarantee costs.</p></div></header>
    <div class="kpis big">
      <div><span>Gross bookings value</span><b>${moneyR(m.gmv)}</b><small class="${change >= 0 ? "up" : "down"}">${change >= 0 ? "+" : ""}${pct(change, 0)} last 7 days vs prior 7</small></div>
      <div><span>Net revenue</span><b>${moneyR(m.net_revenue)}</b><small>commission ${moneyR(m.commission)} less provider fees ${moneyR(m.psp_fees)} and guarantee cost ${moneyR(m.guarantee_cost)}</small></div>
      <div><span>Bookings</span><b>${m.bookings}</b><small>average ${moneyR(m.aov)} \xB7 ${pct(m.repeat_rate, 0)} repeat customers</small></div>
      <div><span>Cancellation rate</span><b>${pct(m.cancellation_rate)}</b><small>refunds ${moneyR(m.refunds)}</small></div>
      <div><span>Refund exposure</span><b>${moneyR(m.refund_exposure)}</b><small>future items still refundable</small></div>
      <div><span>Owed to suppliers</span><b>${moneyR(m.supplier_payable)}</b><small>VAT on commission ${moneyR(m.vat_payable)}</small></div></div>`;
    const maxD = Math.max(1, ...m.daily.map((d) => d.gmv));
    $("#ex-body").innerHTML = `<div class="two">
    <div><h3>Daily bookings value, last 30 days</h3><div class="cols">${m.daily.map((d) => `<i title="${esc(d.date)}: ${esc((d.gmv / 100).toLocaleString("en"))} AED" style="height:${(d.gmv / maxD * 100).toFixed(1)}%"></i>`).join("")}</div><div class="cols-x"><span>${esc(m.daily[0].date.slice(5))}</span><span>today</span></div>
      <h3>By category</h3>${bars(m.by_category.map((r) => ({ label: catName(r.category), value: r.gmv, note: `${pct(r.cancelled / Math.max(r.items, 1), 0)} cancelled` })), (v) => money(v))}</div>
    <div><h3>Suppliers</h3><table class="t stack"><thead><tr><th>Supplier</th><th>Value</th><th>Rating</th><th>Cancelled</th><th>Owed</th></tr></thead><tbody>
      ${m.by_supplier.map((s) => `<tr><td>${esc(s.name_en)}</td><td>${money(s.gmv)}</td><td>${s.rating ?? "n/a"}</td><td>${pct(s.cancel_rate, 0)}</td><td>${money(s.payable)}</td></tr>`).join("")}</tbody></table>
      <h3>Commission scenario</h3><div class="scen"><input type="range" id="sc" min="-3" max="3" step="0.5" value="-1"><span id="sc-l"></span></div><div id="sc-o"></div></div></div>`;
    const sc = $("#sc");
    const run = async () => {
      const d = +sc.value;
      const r = await commissionScenario(c.e, Math.round(d * 100));
      $("#sc-l").textContent = `${d > 0 ? "+" : ""}${d} point${Math.abs(d) === 1 ? "" : "s"}`;
      $("#sc-o").innerHTML = `<p><b>${money(r.scenario_commission)}</b> commission instead of ${money(r.base_commission)} (${r.change >= 0 ? "+" : ""}${money(r.change)}) on the same ${r.items} items.</p><p class="fine">Scenario, not a forecast. Assumes: ${r.assumptions.map(esc).join("; ")}.</p>`;
    };
    sc.oninput = run;
    await run();
  }
  var catName = (k) => ({ marine: "Sea", desert: "Desert", dining: "Dining", mobility: "Chauffeur" })[k ?? ""] ?? (k ?? "");
  async function ask(c, q) {
    const results = [];
    const exec = async (name, input) => {
      const r = await c.rt.execute("intelligence", name, input, { party_id: "p_exec", roles: ["exec"] });
      results.push(r);
      return r;
    };
    if (sampleFn2) {
      try {
        const tools = c.rt.toolsFor("intelligence").map((d) => ({ name: d.name, description: d.description, inputSchema: d.inputSchema, execute: (i) => exec(d.name, i) }));
        const prompt = `You are the WAHA intelligence agent answering an executive. Use the tools; every number you state must come from a tool result in this conversation. Amounts from tools are in fils (divide by 100 for AED) and must be written as "AED 12,345". Label scenarios as scenarios and state their assumptions in one line. Never forecast. Answer in at most 90 words, plain sentences, no headings.

Question: ${q}`;
        const r = await sampleFn2(prompt, { tools, cache: false, modelTier: "default" });
        const v = validateReply(r.text, results);
        return `<div class="answer"><p>${esc(r.text)}</p>${v.ok ? `<small>${pill("Checked", "ok")} every amount matches a tool result</small>` : `<small>${pill("Check failed", "err")} not traceable to a tool result: ${esc(v.flagged.join(", "))}</small>`}<small>Tools used: ${results.length}</small></div>`;
      } catch (err) {
        if (err?.code !== "not_granted") return `<p class="err">${esc(errText(err))}</p>`;
      }
    }
    const m = await exec("get_metrics", {});
    if (/commission/i.test(q)) {
      const d = /(-?\d+(?:\.\d+)?)/.exec(q)?.[1];
      const delta = d ? -Math.abs(+d) : -1;
      const r = await exec("scenario_commission", { delta_percent: delta });
      return `<div class="answer"><p>Scenario: at ${delta} point${Math.abs(delta) === 1 ? "" : "s"} on every commission rate, the same ${r.items} items would have earned ${money(r.scenario_commission)} instead of ${money(r.base_commission)}, a change of ${money(r.change)}.</p><small>Assumes ${esc(r.assumptions.join("; "))}. Offline answer from the scenario tool.</small></div>`;
    }
    if (/cancel/i.test(q)) {
      const p = +(/(\d+)\s*%/.exec(q)?.[1] ?? 30);
      const r = await exec("scenario_cancellations", { reduce_percent: p });
      return `<div class="answer"><p>Scenario: ${r.cancelled_items} items were cancelled, with ${money(r.refunded)} refunded. If ${p}% of them had gone ahead, about ${money(r.commission_recovered)} of commission would have been kept.</p><small>Assumes ${esc(r.assumptions.join("; "))}. Offline answer from the scenario tool.</small></div>`;
    }
    const t2 = m.by_category[0], s = m.by_supplier[0];
    return `<div class="answer"><p>${esc(catName(t2.category))} is the largest category at ${money(t2.gmv)} of ${money(m.gmv)} bookings value. Net revenue is ${money(m.net_revenue)} after provider fees of ${money(m.psp_fees)}. The top supplier is ${esc(s.name_en)} at ${money(s.gmv)}, rated ${s.rating ?? "n/a"}.</p><small>Offline answer from the metrics tool.</small></div>`;
  }

  // web/proof.json
  var proof_default = {
    generated_at: "2026-12-17T15:37:47.585Z",
    postgres: "PostgreSQL 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1) on x86_64-pc-linux-gnu, compiled by gcc (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0, 64-bit",
    node: "v22.23.5",
    results: [
      {
        id: "appendix-a",
        ref: "Appendix A",
        title: "End-to-end: Arabic request to executive dashboard",
        ok: true,
        ms: 289,
        evidence: {
          steps: [
            {
              step: "register_verify",
              party: "cus_mxrq3ufe1a5gx3"
            },
            {
              step: "understand",
              parsed: {
                city: "Dubai",
                party_size: 6,
                budget_major: 15e3,
                dates: [
                  "2026-12-19",
                  "2026-12-20"
                ],
                concepts: [],
                weekend: true,
                language: "ar"
              }
            },
            {
              step: "itinerary",
              option: "Signature weekend",
              total: "AED\xA014,091.00",
              components: 5,
              suppliers: 4
            },
            {
              step: "inventory_hold",
              held: 5,
              expires_at: "2026-12-17T08:10:00.000Z"
            },
            {
              step: "payment_and_master_booking",
              booking_id: "bk_mxrq3ujj14i9emb",
              items: 5
            },
            {
              step: "supplier_instructions_and_confirmation",
              supplier_messages: 5
            },
            {
              step: "ops_monitoring",
              awaiting_before: 5,
              awaiting_after: 0
            },
            {
              step: "ledger",
              paid: 1409100,
              commission: 183e3,
              vat_on_commission: 9150,
              supplier_liabilities: 1216950
            },
            {
              step: "feedback",
              feedback_request_en: "Noura, we hope your weekend was special. How was Private dune camp with dinner, Chauffeured V-Class, 7 seats, Azure 62, private yacht, Chef Maryam, Emirati tasting menu? Two taps per experience help us and each supplier improve."
            },
            {
              step: "executive_dashboard",
              gmv: 1409100,
              net_revenue: 147672,
              payouts: 4
            }
          ]
        },
        memory_ok: true,
        pg_stats: {
          transactions: 32,
          retries: 0,
          statements: 1252
        }
      },
      {
        id: "ec-01",
        ref: "17.1",
        title: "Customer pays but booking confirmation fails",
        ok: true,
        ms: 142,
        evidence: {
          first: {
            intent_id: "pi_mxrq3ut26g7ndyu",
            status: "confirmed",
            booking_id: "bk_mxrq3utr6xotgdk"
          },
          second: {
            intent_id: "pi_mxrq3uud7hhmc51",
            status: "refunded",
            reason: "inventory lost before confirmation"
          }
        },
        memory_ok: true,
        pg_stats: {
          transactions: 25,
          retries: 0,
          statements: 819
        }
      },
      {
        id: "ec-02",
        ref: "17.2",
        title: "Supplier becomes unavailable after payment (WAHA guarantee)",
        ok: true,
        ms: 118,
        evidence: {
          rebooked: {
            status: "rebooked",
            new_item_id: "bi_mxrq3v2lbijgknw",
            waha_absorbed_minor: 170100
          },
          guarantee_cost: "AED\xA01,701.00"
        },
        memory_ok: true,
        pg_stats: {
          transactions: 12,
          retries: 0,
          statements: 655
        }
      },
      {
        id: "ec-03",
        ref: "17.3",
        title: "Two customers book the same inventory at the same moment",
        ok: true,
        ms: 232,
        evidence: {
          attempts: 20,
          won: 1,
          lost: 19,
          store: "postgres",
          alternatives: [
            "Azure 62, private yacht",
            "Noor 44, private yacht",
            "Sahil 88, superyacht"
          ]
        },
        memory_ok: true,
        pg_stats: {
          transactions: 62,
          retries: 0,
          statements: 1525
        }
      },
      {
        id: "pool",
        ref: "\xA75 inventory",
        title: "Seat-based inventory never oversells",
        ok: true,
        ms: 180,
        evidence: {
          capacity: 40,
          party: 4,
          attempts: 12,
          holds: 10
        },
        memory_ok: true,
        pg_stats: {
          transactions: 53,
          retries: 0,
          statements: 1318
        }
      },
      {
        id: "ec-04",
        ref: "17.4",
        title: "Supplier changes price after a quote",
        ok: true,
        ms: 57,
        evidence: {
          booked_at: "AED\xA01,575.00",
          booking: "bk_mxrq3vtitsq6cpm",
          requote: {
            old: "AED\xA01,575.00",
            new: "AED\xA01,890.00"
          }
        },
        memory_ok: true,
        pg_stats: {
          transactions: 13,
          retries: 0,
          statements: 534
        }
      },
      {
        id: "ec-05",
        ref: "17.5",
        title: "Partial cancellation with proportional reversal",
        ok: true,
        ms: 65,
        evidence: {
          preview: {
            item_id: "bi_mxrq3vyyvngq7kh",
            refund_pct: 100,
            refund_minor: 113400,
            fee_minor: 0,
            currency: "AED"
          },
          refunded: "AED\xA01,134.00",
          late_preview: {
            item_id: "bi_mxrq3vywvk30bly",
            refund_pct: 50,
            refund_minor: 21e4,
            fee_minor: 21e4,
            currency: "AED"
          }
        },
        memory_ok: true,
        pg_stats: {
          transactions: 11,
          retries: 0,
          statements: 589
        }
      },
      {
        id: "ec-06",
        ref: "17.6",
        title: "Payment provider unavailable",
        ok: true,
        ms: 83,
        evidence: {
          holds_until: "2026-12-17T08:20:00.000Z",
          booking: "bk_mxrq3w67xswd2kc",
          charges: 1
        },
        memory_ok: true,
        pg_stats: {
          transactions: 11,
          retries: 0,
          statements: 491
        }
      },
      {
        id: "ec-09",
        ref: "17.9",
        title: "Supplier fails to acknowledge in time",
        ok: true,
        ms: 56,
        evidence: {
          booking_id: "bk_mxrq3wcrz7re451",
          escalated: [
            "bi_mxrq3wctz8yjlj6"
          ]
        },
        memory_ok: true,
        pg_stats: {
          transactions: 10,
          retries: 0,
          statements: 478
        }
      },
      {
        id: "ec-10",
        ref: "17.10",
        title: "AI recommends an experience that is then taken",
        ok: true,
        ms: 94,
        evidence: {
          message: "Azure 62, private yacht was just taken by another customer. Nothing was held.",
          logged_calls: 2
        },
        memory_ok: true,
        pg_stats: {
          transactions: 16,
          retries: 0,
          statements: 818
        }
      },
      {
        id: "ec-11",
        ref: "17.11",
        title: "Arabic and mixed-language requests",
        ok: true,
        ms: 6,
        evidence: {
          appendix_a: {
            city: "Dubai",
            party_size: 6,
            budget_major: 15e3,
            dates: [
              "2026-12-19",
              "2026-12-20"
            ],
            concepts: [],
            weekend: true,
            language: "ar"
          },
          mixed: {
            city: "Dubai",
            party_size: 8,
            budget_major: 9e3,
            dates: [
              "2026-12-18"
            ],
            concepts: [
              "yacht"
            ],
            weekend: false,
            language: "mixed"
          },
          gulf: {
            city: null,
            party_size: null,
            budget_major: null,
            dates: [
              "2026-12-18"
            ],
            concepts: [
              "desert",
              "dinner"
            ],
            weekend: false,
            language: "ar"
          }
        },
        memory_ok: true,
        pg_stats: {
          transactions: 0,
          retries: 0,
          statements: 0
        }
      },
      {
        id: "ec-13",
        ref: "17.13",
        title: "Refund initiated twice",
        ok: true,
        ms: 65,
        evidence: {
          first: {
            refund_id: "rf_mxrq3wv61423v6ob",
            status: "pending"
          },
          approval: "awaiting_approval"
        },
        memory_ok: true,
        pg_stats: {
          transactions: 15,
          retries: 0,
          statements: 591
        }
      },
      {
        id: "ec-14",
        ref: "17.14",
        title: "Bookings that cross a public holiday, other countries and currencies",
        ok: true,
        ms: 51,
        evidence: {
          uae_holiday: [
            {
              label: "2 h at base rate",
              amount: 36e3
            },
            {
              label: "2 h at +25%",
              amount: 45e3
            }
          ],
          ksa: "SAR\xA03,726.00",
          kuwait: "KWD\xA0171.000"
        },
        memory_ok: true,
        pg_stats: {
          transactions: 8,
          retries: 0,
          statements: 436
        }
      },
      {
        id: "ec-18",
        ref: "17.18",
        title: "AI agent attempts an action outside its permissions",
        ok: true,
        ms: 53,
        evidence: {
          refused: [
            "issue_refund",
            "change_commission"
          ]
        },
        memory_ok: true,
        pg_stats: {
          transactions: 14,
          retries: 0,
          statements: 496
        }
      },
      {
        id: "ec-19",
        ref: "17.19",
        title: "Malicious user manipulates commission values",
        ok: true,
        ms: 41,
        evidence: {
          new_rule: "cm_marine_ae@v2",
          denied: 1
        },
        memory_ok: true,
        pg_stats: {
          transactions: 9,
          retries: 0,
          statements: 392
        }
      },
      {
        id: "ec-20",
        ref: "17.20",
        title: "Reconciliation discrepancy",
        ok: true,
        ms: 89,
        evidence: {
          case: "rc_mxrq3xi21a5piuo6",
          receivable: 5e3
        },
        memory_ok: true,
        pg_stats: {
          transactions: 15,
          retries: 0,
          statements: 595
        }
      },
      {
        id: "ledger",
        ref: "\xA710 ledger",
        title: "Ledger invariants enforced by the store",
        ok: true,
        ms: 34,
        evidence: {
          ok: true
        },
        memory_ok: true,
        pg_stats: {
          transactions: 2,
          retries: 0,
          statements: 342
        }
      }
    ]
  };

  // web/vitest.json
  var vitest_default = { numPassedTests: 36, numTotalTests: 36, numFailedTests: 0, startTime: 1797521868100 };

  // web/src/proof.ts
  var STEPS = [
    ["Customer registers and verifies (OTP)", "working", "OTP issued and checked by the engine; SMS delivery simulated"],
    ["Arabic request understood", "working", "Claude with tool use when available; rule-based Gulf Arabic parser as fallback and cross-check"],
    ["Itineraries built from live inventory", "working", "Every option is a real quote with VAT, priced by the rules engine"],
    ["Multi-supplier availability, held all-or-nothing", "working", "Exclusion constraint in PostgreSQL; same rule in the browser store"],
    ["Payment", "simulated", "Simulated provider with idempotent charges, fees and a settlement file"],
    ["Master booking and supplier bookings", "working", "One booking, one item per supplier component"],
    ["Supplier instructions", "simulated", "WhatsApp messages with accept and decline; no message leaves the page"],
    ["Customer confirmation", "simulated", "WhatsApp text generated and stored; delivery simulated"],
    ["Operations monitoring", "working", "Acknowledgement timers, escalations, guarantee path, recovery job"],
    ["Ledger: payment, commission, VAT, supplier liabilities", "working", "Double entry, integer minor units, balanced and append-only, enforced by the store"],
    ["Personalised feedback request", "working", "Sent when every item completes; ratings update supplier analytics"],
    ["Supplier analytics and executive dashboard", "working", "Computed from journal lines and bookings, no stored totals"]
  ];
  var SIMULATED = [
    ["Where the engine runs", "In this demo the whole engine runs inside your browser so it can be opened anywhere. In production it runs server-side behind the API in section E; the app never holds other customers' data"],
    ["Payment provider", "Network International, Checkout.com, Tap, HyperPay or Stripe (decision in Phase 0)"],
    ["WhatsApp Business and SMS", "Meta WhatsApp Cloud API via a BSP; Unifonic or Twilio for SMS"],
    ["UAE Pass, document OCR, maps, weather", "Proposed for later phases; not in this prototype"],
    ["Language model", "Claude through the page's sample capability when you grant it; otherwise the rule-based fallback answers"],
    ["Synthetic history", "Four weeks of fictional customers and bookings, created through the engine"]
  ];
  function proofView() {
    const p = proof_default;
    const v = vitest_default;
    return `<section class="page proof"><header class="ph"><div><h1>What is real in this prototype</h1>
    <p>The booking engine, pricing, ledger and agent governance are working code. The same scenarios pass against this page's in-memory store and against PostgreSQL ${esc(String(p.postgres).split(" ")[1])}. Integrations are simulated and labelled.</p></div></header>
    <div class="kpis">
      <div><span>Automated tests</span><b>${v.numPassedTests}/${v.numTotalTests}</b><small>vitest, memory and PostgreSQL</small></div>
      <div><span>Edge cases with tests</span><b>${p.results.filter((r) => r.id.startsWith("ec-")).length}</b><small>of the 20 in section 17</small></div>
      <div><span>Concurrent holds, one car fleet</span><b>100 \u2192 3</b><small>exactly 3 win on PostgreSQL</small></div>
      <div><span>Unbalanced journal entries accepted</span><b>0</b><small>rejected at commit by PostgreSQL</small></div></div>
    <div class="two"><div><h3>Appendix A, step by step</h3><ol class="steps">${STEPS.map(([s, k, n]) => `<li>${pill(k === "working" ? "Working" : "Simulated", k)}<b>${esc(s)}</b><small>${esc(n)}</small></li>`).join("")}</ol>
      <h3>Simulated, and what replaces it</h3><table class="t stack"><tbody>${SIMULATED.map(([a, b]) => `<tr><td><b>${esc(a)}</b></td><td>${esc(b)}</td></tr>`).join("")}</tbody></table></div>
    <div><h3>Scenario results</h3><p class="fine">PostgreSQL column: run in the build environment on ${esc(String(p.generated_at).slice(0, 10))}, ${esc(String(p.postgres).split(",")[0])}. Browser column: runs now, in this page.</p>
      <table class="t" id="sc-t"><thead><tr><th>Ref</th><th>Scenario</th><th>PostgreSQL</th><th>Browser</th></tr></thead><tbody>
      ${p.results.map((r) => `<tr data-id="${esc(r.id)}"><td>${esc(r.ref)}</td><td>${esc(r.title)}</td><td>${r.ok ? pill("Pass", "ok") : pill("Fail", "err")} <small>${esc(r.ms)} ms</small></td><td class="br">${pill("Not run", "muted")}</td></tr>`).join("")}</tbody></table>
      <button class="btn primary" id="run-all">Run all scenarios in this browser</button>
      <h3>Race, live</h3><p class="fine">20 customers try to hold the same yacht at the same moment, in a fresh store.</p><button class="btn" id="race">Start the race</button><div id="race-o"></div></div></div>
    <h3>Ledger, now</h3><div id="ledger"></div></section>`;
  }
  function mountProof(c) {
    $("#run-all").onclick = async () => {
      const btn = $("#run-all");
      btn.disabled = true;
      for (const s of SCENARIOS) {
        const cell = document.querySelector(`#sc-t tr[data-id="${s.id}"] .br`);
        if (cell) cell.innerHTML = pill("Running", "info");
        const r = await runScenario(s, new MemStore());
        if (cell) cell.innerHTML = `${r.ok ? pill("Pass", "ok") : pill("Fail", "err")} <small>${r.ms} ms</small>${r.ok ? "" : `<small class="err">${esc(r.error)}</small>`}`;
      }
      btn.disabled = false;
    };
    $("#race").onclick = async () => {
      const s = SCENARIOS.find((x) => x.id === "ec-03");
      $("#race-o").innerHTML = '<p class="muted">Racing\u2026</p>';
      const r = await runScenario(s, new MemStore());
      const ev = r.evidence ?? {};
      $("#race-o").innerHTML = r.ok ? `<div class="race">${Array.from({ length: ev.attempts }, (_, i) => `<i class="${i === 0 ? "win" : ""}"></i>`).join("")}</div><p><b>${ev.won}</b> hold won, <b>${ev.lost}</b> refused with SLOT_UNAVAILABLE and shown alternatives: ${esc((ev.alternatives ?? []).join(", "))}.</p><p class="fine">In the browser the store serialises transactions. On PostgreSQL the same test runs truly concurrently and the exclusion constraint decides.</p>` : `<p class="err">${esc(r.error)}</p>`;
    };
    refreshProof(c);
  }
  async function refreshProof(c) {
    const el = $("#ledger");
    if (!el) return;
    const tb = await c.e.trialBalance();
    const groups = [["A:", "Assets"], ["L:", "Liabilities"], ["R:", "Revenue"], ["X:", "Expenses"]];
    el.innerHTML = `<div class="kpis sm"><div><span>Journal lines</span><b>${tb.lines.toLocaleString("en")}</b></div>${Object.entries(tb.totals_by_currency).map(([cur, v]) => `<div><span>Sum of all lines, ${esc(cur)}</span><b>${money(Math.abs(v), cur)}</b><small>must be zero</small></div>`).join("")}</div>
    <div class="ledger-g">${groups.map(([p, name]) => {
      const rows = tb.accounts.filter((a) => a.account.startsWith(p));
      const agg = /* @__PURE__ */ new Map();
      for (const a of rows) {
        const k = a.account.startsWith("L:supplier:") ? "L:supplier (all suppliers)" : a.account.replace(/:AED$/, "");
        agg.set(k, (agg.get(k) ?? 0) + a.balance);
      }
      return `<div><h4>${name}</h4><table class="t mono"><tbody>${[...agg].map(([k, v]) => `<tr><td>${esc(k)}</td><td class="${v > 0 ? "dr" : "cr"} nw">${v === 0 ? "" : v > 0 ? "Dr " : "Cr "}${esc((Math.abs(v) / 100).toLocaleString("en", { minimumFractionDigits: 2 }))}</td></tr>`).join("")}</tbody></table></div>`;
    }).join("")}</div>`;
  }

  // web/src/app.ts
  {
    let shell2 = function() {
      $("#nav").innerHTML = VIEWS.map((v) => `<a href="#${v}" data-v="${v}"><span class="l">${LABEL[v]}</span><span class="s">${SHORT[v]}</span></a>`).join("");
      $("#lang").onclick = () => {
        ctx.lang = ctx.lang === "ar" ? "en" : "ar";
        $("#lang").textContent = ctx.lang === "ar" ? "English" : "\u0639\u0631\u0628\u064A";
        render2();
      };
      $("#lang").textContent = "English";
      $$("[data-adv]").forEach((b) => b.onclick = async () => {
        ctx.e.advance(+b.dataset.adv);
        const esc1 = await ctx.e.escalateOverdue();
        const done = await ctx.e.completeDue();
        ctx.toast(`Clock moved ${b.dataset.adv} h. Timers ran: ${esc1.length} escalated, ${done} completed.`, "ok");
        ctx.refresh();
      });
    }, route2 = function() {
      const h = location.hash.slice(1);
      view = VIEWS.includes(h) ? h : "customer";
      render2();
    }, render2 = function() {
      $$("#nav a").forEach((a) => a.classList.toggle("on", a.dataset.v === view));
      const main = $("#main");
      if (view === "customer") {
        main.innerHTML = customerView(ctx);
        mountCustomer(ctx);
      }
      if (view === "suppliers") {
        main.innerHTML = suppliersView(ctx);
        mountSuppliers(ctx);
      }
      if (view === "operations") {
        main.innerHTML = opsView();
        mountOps(ctx);
      }
      if (view === "executive") {
        main.innerHTML = execView();
        mountExec(ctx);
      }
      if (view === "proof") {
        main.innerHTML = proofView();
        mountProof(ctx);
      }
      const g = window.gsap;
      if (g && !matchMedia("(prefers-reduced-motion: reduce)").matches) g.from("#main > section > *", { y: 14, opacity: 0, duration: 0.5, stagger: 0.05, ease: "power2.out", clearProps: "all" });
    }, refreshView2 = function() {
      if (view === "customer") refreshCustomer(ctx);
      if (view === "suppliers") refreshSuppliers(ctx);
      if (view === "operations") refreshOps(ctx);
      if (view === "executive") refreshExec(ctx);
      if (view === "proof") refreshProof(ctx);
    };
    shell = shell2, route = route2, render = render2, refreshView = refreshView2;
    const VIEWS = ["customer", "suppliers", "operations", "executive", "proof"];
    const LABEL = { customer: "Customer app", suppliers: "Suppliers", operations: "Operations", executive: "Executive", proof: "Engineering proof" };
    const SHORT = { customer: "Customer", suppliers: "Suppliers", operations: "Ops", executive: "Executive", proof: "Proof" };
    let view = "customer";
    let ctx;
    const boot = $("#boot");
    const bar = $("#boot-bar");
    async function start() {
      const store = new MemStore();
      const { e, rt } = await buildDemo(store, {
        live: true,
        onProgress: (p) => {
          bar.style.width = `${Math.round(p * 100)}%`;
          $("#boot-p").textContent = `${Math.round(p * 100)}%`;
          return new Promise((r) => setTimeout(r, 0));
        }
      });
      let timer = 0;
      ctx = {
        e,
        rt,
        store,
        lang: "ar",
        customer: null,
        refresh() {
          clearTimeout(timer);
          timer = window.setTimeout(refreshView2, 60);
        },
        toast(msg, kind = "ok") {
          const t2 = document.createElement("div");
          t2.className = `toast ${kind}`;
          t2.textContent = msg;
          $("#toasts").append(t2);
          setTimeout(() => t2.classList.add("out"), 4200);
          setTimeout(() => t2.remove(), 4800);
        }
      };
      e.onChange = () => ctx.refresh();
      await initAI();
      try {
        setSample(await window.claude?.use?.("sample"));
      } catch {
        setSample(null);
      }
      boot.remove();
      document.body.classList.add("ready");
      shell2();
      route2();
      addEventListener("hashchange", route2);
      const chrome = () => {
        const nav = $("#nav");
        const fixed = getComputedStyle(nav).position === "fixed";
        document.documentElement.style.setProperty("--chrome", `${$(".top").offsetHeight + (fixed ? nav.offsetHeight : 0)}px`);
      };
      chrome();
      addEventListener("resize", chrome);
      addEventListener("orientationchange", chrome);
      setInterval(() => {
        $("#clock").textContent = when(e.now());
        if (view === "customer") tickCustomer(ctx);
      }, 1e3);
    }
    start().catch((err) => {
      $("#boot-p").textContent = `Could not start: ${esc(err?.message ?? err)}`;
      console.error(err);
    });
  }
  var shell;
  var route;
  var render;
  var refreshView;
})();
