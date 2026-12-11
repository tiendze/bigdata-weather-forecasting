import { useId } from 'react';

export function Laptop({ leader = false }) {
  const id = useId();
  return <svg className="laptop-art" aria-hidden="true" viewBox="0 0 156 94">
    <defs>
      <linearGradient id={`${id}-screen`} x2=".85" y2="1">
        <stop stopColor={leader ? 'var(--device-screen-lead)' : 'var(--device-screen-peer)'} /><stop offset="1" stopColor="var(--device-screen-shade)" />
      </linearGradient>
      <linearGradient id={`${id}-body`} x2="0" y2="1">
        <stop stopColor="var(--device-base)" /><stop offset="1" stopColor="var(--device-base-shade)" />
      </linearGradient>
    </defs>
    <ellipse cx="78" cy="84" rx="73" ry="6" fill="var(--shadow)" opacity=".54" />
    <rect x="23" y="7" width="110" height="65" rx="6" fill="var(--device-frame)" stroke="var(--device-edge)" strokeWidth="1.6" />
    <rect x="28" y="12" width="100" height="53" rx="3" fill={`url(#${id}-screen)`} />
    <path d="M28 26 50 12h38L28 53Z" fill="var(--device-reflection)" opacity=".055" />
    <path d="M33 27h90M33 40h90M33 53h90M47 16v46m19-46v46m19-46v46m19-46v46" opacity=".34" stroke="var(--device-grid)" strokeWidth=".7" />
    <g fill="none" stroke={leader ? 'var(--device-lead-ink)' : 'var(--device-peer-ink)'} strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round">
      {leader ? <>
        <path d="M78 35v7m-23 4v-4h46v4" />
        <rect x="72" y="24" width="12" height="11" rx="2" />
        <rect x="49" y="46" width="12" height="9" rx="2" />
        <rect x="95" y="46" width="12" height="9" rx="2" />
      </> : <>
        <ellipse cx="58" cy="31" rx="10" ry="4" />
        <path d="M48 31v16c0 5 20 5 20 0V31M48 39c0 5 20 5 20 0M68 40h21" />
        <rect x="89" y="32" width="17" height="16" rx="3" />
        <path d="M93 29v3m9-3v3m-9 16v3m9-3v3m4-14h3m-3 6h3m-13-5h4v4h-4z" />
      </>}
    </g>
    <path d="M23 70h110l17 10a2 2 0 0 1-1 4H7a2 2 0 0 1-1-4Z" fill={`url(#${id}-body)`} stroke="var(--device-edge)" strokeWidth=".9" />
    <path d="M62 73h32l6 4H56Z" fill="var(--device-base-shade)" /><path d="M12 80h132" stroke="var(--device-reflection)" opacity=".35" />
  </svg>;
}
