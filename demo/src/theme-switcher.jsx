import { useEffect, useState } from 'react';
import { Icon } from './ui';

const choices = [
  ['light', 'sun', 'Sáng'],
  ['dark', 'moon', 'Tối'],
  ['system', 'monitor', 'Hệ thống'],
];
const system = window.matchMedia('(prefers-color-scheme: light)');

function applyTheme(preference) {
  const theme = preference === 'system' ? (system.matches ? 'light' : 'dark') : preference;
  const root = document.documentElement;
  root.dataset.theme = theme;
  root.dataset.themePreference = preference;
  document.querySelector('meta[name="theme-color"]').content = getComputedStyle(root).getPropertyValue('--bg').trim();
}

export function ThemeSwitcher() {
  const [preference, setPreference] = useState(() => document.documentElement.dataset.themePreference || 'dark');

  useEffect(() => {
    if (preference !== 'system') return;
    const sync = () => {
      if (document.documentElement.dataset.themePreference === 'system') applyTheme('system');
    };
    sync();
    system.addEventListener('change', sync);
    return () => system.removeEventListener('change', sync);
  }, [preference]);

  function choose(theme) {
    applyTheme(theme);
    setPreference(theme);
    try { localStorage.setItem('bdwf.theme', theme); } catch {}
  }

  return <div className="theme-switch" role="group" aria-label="Chế độ giao diện">
    {choices.map(([theme, icon, label]) => <button key={theme} type="button" aria-label={label} title={label}
      aria-pressed={preference === theme} onClick={() => choose(theme)}><Icon name={icon} size={16} /></button>)}
  </div>;
}
