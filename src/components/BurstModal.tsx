import React, { useState } from 'react';
import { X } from 'lucide-react';

interface BurstModalProps {
  open: boolean;
  onClose: () => void;
  onSubmit: (payload: { country: string; event_code: string; n: number }) => Promise<void>;
}

const PRESETS = [
  { label: 'Ukraine Fight (UP · 190)', country: 'UP', event_code: '190', n: 800 },
  { label: 'France Protest (FR · 141)', country: 'FR', event_code: '141', n: 450 },
  { label: 'Cold-start Canary (ZZ · 999)', country: 'ZZ', event_code: '999', n: 120 },
];

export const BurstModal: React.FC<BurstModalProps> = ({ open, onClose, onSubmit }) => {
  const [country, setCountry] = useState('UP');
  const [eventCode, setEventCode] = useState('190');
  const [count, setCount] = useState(800);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  if (!open) return null;

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError('');
    if (!country.trim() || !eventCode.trim() || count < 10) {
      setError('Enter a valid FIPS country code, CAMEO event code, and at least 10 events.');
      return;
    }
    setSubmitting(true);
    try {
      await onSubmit({
        country: country.trim().toUpperCase(),
        event_code: eventCode.trim(),
        n: Number(count),
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to inject burst');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/40 p-4"
      role="dialog"
      aria-modal="true"
      aria-labelledby="burst-modal-title"
    >
      <div className="w-full max-w-md bg-white border border-slate-200 rounded-lg shadow-lg">
        <div className="flex items-center justify-between px-5 py-4 border-b border-slate-200">
          <div>
            <h2 id="burst-modal-title" className="text-base font-semibold text-slate-900">
              Inject synthetic burst
            </h2>
            <p className="text-xs text-slate-500 mt-0.5">
              Mirrors make burst (--follow-replay) using exact z-score burst detection.
            </p>
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close burst dialog"
            className="p-1.5 text-slate-400 hover:text-slate-700 rounded-md transition-colors"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="p-5 space-y-4">
          <div className="flex flex-wrap gap-2">
            {PRESETS.map((p) => (
              <button
                key={p.label}
                type="button"
                onClick={() => {
                  setCountry(p.country);
                  setEventCode(p.event_code);
                  setCount(p.n);
                }}
                className="px-2.5 py-1 text-xs font-medium text-slate-700 bg-slate-100 hover:bg-slate-200 rounded-md transition-colors whitespace-nowrap"
              >
                {p.label}
              </button>
            ))}
          </div>

          <div className="grid grid-cols-2 gap-4">
            <div>
              <label htmlFor="burst-country" className="block text-xs font-medium text-slate-700 mb-1.5">
                Country code (FIPS)
              </label>
              <input
                id="burst-country"
                type="text"
                value={country}
                onChange={(e) => setCountry(e.target.value.toUpperCase())}
                maxLength={3}
                placeholder="UP"
                className="w-full px-3 py-2 text-sm font-mono bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
              />
            </div>
            <div>
              <label htmlFor="burst-code" className="block text-xs font-medium text-slate-700 mb-1.5">
                CAMEO event code
              </label>
              <input
                id="burst-code"
                type="text"
                value={eventCode}
                onChange={(e) => setEventCode(e.target.value)}
                maxLength={4}
                placeholder="190"
                className="w-full px-3 py-2 text-sm font-mono bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
              />
            </div>
          </div>

          <div>
            <label htmlFor="burst-count" className="block text-xs font-medium text-slate-700 mb-1.5">
              Events to inject
            </label>
            <input
              id="burst-count"
              type="number"
              min={10}
              max={10000}
              value={count}
              onChange={(e) => setCount(Number(e.target.value))}
              className="w-full px-3 py-2 text-sm font-mono tabular-nums bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
            />
          </div>

          {error && <p className="text-xs text-red-600">{error}</p>}

          <div className="flex items-center justify-end gap-2 pt-2 border-t border-slate-100">
            <button
              type="button"
              onClick={onClose}
              className="px-4 py-2 text-xs font-medium text-slate-700 bg-white border border-slate-300 rounded-md hover:bg-slate-50 transition-colors whitespace-nowrap"
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={submitting}
              className="px-4 py-2 text-xs font-medium text-white bg-blue-700 rounded-md hover:bg-blue-800 disabled:opacity-50 transition-colors whitespace-nowrap"
            >
              {submitting ? 'Injecting...' : 'Inject events'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
};
