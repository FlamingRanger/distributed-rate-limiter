"use client";

import { useState } from "react";
import { SaveError, saveRules } from "@/lib/api";
import { switchAlgorithm, toDraft, toRule, type RuleDraft } from "@/lib/rules";
import type { Algorithm, FailurePolicy, Rule, RuleSet } from "@/lib/types";
import { buttonClass, Card, inputClass, primaryButtonClass } from "./ui";

function Field({ label, value, onChange }: { label: string; value: string; onChange: (v: string) => void }) {
  return (
    <label className="text-sm">
      <span className="mb-1 block text-muted">{label}</span>
      <input className={inputClass} inputMode="decimal" value={value} onChange={(e) => onChange(e.target.value)} />
    </label>
  );
}

function RuleFields({ rule, draft, onChange }: { rule: Rule; draft: RuleDraft; onChange: (d: RuleDraft) => void }) {
  return (
    <fieldset className="rounded-lg border border-line p-3">
      <legend className="px-1 text-sm font-semibold">{rule.id}</legend>
      <p className="mb-3 break-all text-xs text-muted">
        {rule.match.route_prefix} · tier {rule.match.tier} · {rule.upstream}
      </p>
      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <label className="text-sm">
          <span className="mb-1 block text-muted">Algorithm</span>
          <select
            className={inputClass}
            value={draft.algorithm}
            onChange={(e) => onChange(switchAlgorithm(draft, e.target.value as Algorithm))}
          >
            <option value="token_bucket">token_bucket</option>
            <option value="sliding_window">sliding_window</option>
          </select>
        </label>
        {draft.algorithm === "token_bucket" ? (
          <>
            <Field label="Capacity (burst size)" value={draft.capacity} onChange={(capacity) => onChange({ ...draft, capacity })} />
            <Field label="Refill per second" value={draft.refill} onChange={(refill) => onChange({ ...draft, refill })} />
          </>
        ) : (
          <>
            <Field label="Limit (requests)" value={draft.limit} onChange={(limit) => onChange({ ...draft, limit })} />
            <Field label="Window (seconds)" value={draft.windowSec} onChange={(windowSec) => onChange({ ...draft, windowSec })} />
          </>
        )}
        <label className="text-sm">
          <span className="mb-1 block text-muted">If Redis fails</span>
          <select
            className={inputClass}
            value={draft.failurePolicy}
            onChange={(e) => onChange({ ...draft, failurePolicy: e.target.value as FailurePolicy })}
          >
            <option value="fallback_local">fallback_local</option>
            <option value="fail_open">fail_open</option>
          </select>
        </label>
      </div>
    </fieldset>
  );
}

interface Props {
  rules: RuleSet | null;
  /** Highest rule version any gateway node reports. */
  liveVersion: number;
  error: string | null;
  onLoaded: (set: RuleSet) => void;
  onReload: () => Promise<void>;
}

export function RuleEditor({ rules, liveVersion, error, onLoaded, onReload }: Props) {
  // Only edited rules have a draft; the others follow the server.
  const [drafts, setDrafts] = useState<Record<string, RuleDraft>>({});
  const [baseVersion, setBaseVersion] = useState(0);
  const [token, setToken] = useState("");
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState<{ ok: boolean; text: string } | null>(null);

  const dirty = Object.keys(drafts).length > 0;
  const outdated = dirty && liveVersion > baseVersion;

  function edit(id: string, draft: RuleDraft) {
    if (!rules) return;
    if (!dirty) setBaseVersion(rules.version);
    setDrafts((d) => ({ ...d, [id]: draft }));
    setMessage(null);
  }

  async function discard() {
    setDrafts({});
    setMessage(null);
    await onReload();
  }

  async function save() {
    if (!rules) return;
    let next: RuleSet;
    try {
      next = {
        // The version the edits started from, so a newer change is not overwritten.
        version: baseVersion,
        rules: rules.rules.map((r) => {
          const d = drafts[r.id];
          if (!d) return r;
          try {
            return toRule(r, d);
          } catch (e) {
            throw new Error(`${r.id}: ${(e as Error).message}`);
          }
        }),
      };
    } catch (e) {
      setMessage({ ok: false, text: (e as Error).message });
      return;
    }
    setSaving(true);
    try {
      const saved = await saveRules(next, token);
      setDrafts({});
      onLoaded(saved);
      setMessage({ ok: true, text: `Saved as version ${saved.version}. Both gateway nodes pick it up live.` });
    } catch (e) {
      const status = e instanceof SaveError ? e.status : 0;
      const text =
        status === 401
          ? "Wrong or missing admin token."
          : status === 409
            ? "Someone else changed the rules. Press Discard and reload, then make your edit again."
            : status === 0
              ? "Could not reach the gateway."
              : (e as Error).message;
      setMessage({ ok: false, text });
    } finally {
      setSaving(false);
    }
  }

  return (
    <Card
      title="Rate limit rules"
      note="Anyone can read the rules. Saving needs the admin token, which stays in this tab's memory and is forgotten on reload."
    >
      {error ? <p className="mb-3 text-sm">Could not load rules: {error}</p> : null}
      {!rules ? (
        <p className="text-sm text-muted">Loading rules…</p>
      ) : (
        <form
          onSubmit={(e) => {
            e.preventDefault();
            save();
          }}
          className="space-y-3"
        >
          <p className="text-sm text-muted">
            Version {rules.version}
            {dirty ? " · unsaved changes" : ""}
          </p>
          {outdated ? (
            <p className="rounded-lg border-2 p-3 text-sm" style={{ borderColor: "var(--warning)" }}>
              The rules moved to version {liveVersion} while you were editing. Saving will be refused: discard and reload first.
            </p>
          ) : null}
          {rules.rules.map((r) => (
            <RuleFields key={r.id} rule={r} draft={drafts[r.id] ?? toDraft(r)} onChange={(d) => edit(r.id, d)} />
          ))}
          <div className="flex flex-wrap items-end gap-3">
            <label className="text-sm">
              <span className="mb-1 block text-muted">Admin token</span>
              <input
                type="password"
                autoComplete="off"
                className={inputClass}
                value={token}
                onChange={(e) => setToken(e.target.value)}
              />
            </label>
            <button type="submit" className={primaryButtonClass} disabled={!dirty || !token || saving}>
              {saving ? "Saving…" : "Save rules"}
            </button>
            <button type="button" className={buttonClass} onClick={discard} disabled={saving}>
              Discard and reload
            </button>
          </div>
          {message ? (
            <p role="alert" className="rounded-lg border-2 p-3 text-sm" style={{ borderColor: message.ok ? "var(--good)" : "var(--critical)" }}>
              {message.text}
            </p>
          ) : null}
        </form>
      )}
    </Card>
  );
}
