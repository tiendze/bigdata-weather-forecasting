import { useEffect, useId, useRef, useState } from 'react';
import { Icon } from './ui';

const normalize = (value) => value.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replaceAll('đ', 'd');

export function MenuSelect({ label, value, choices, onChange, searchable = false, compact = false, placeholder }) {
  const uid = useId();
  const labelId = `${uid}-label`;
  const listId = `${uid}-list`;
  const trigger = useRef(null);
  const search = useRef(null);
  const option = useRef(null);
  const root = useRef(null);
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [index, setIndex] = useState(0);
  const matches = choices.filter(([id, name]) => !query || normalize(`${name} ${id}`).includes(normalize(query.trim())));
  const activeId = open && matches[index] ? `${listId}-${index}` : undefined;
  const selected = choices.find(([id]) => String(id) === String(value));

  useEffect(() => {
    if (open && searchable) search.current?.focus();
  }, [open, searchable]);

  useEffect(() => {
    if (!open) return;
    option.current?.scrollIntoView({ block: 'nearest' });
  }, [open, index]);

  useEffect(() => {
    if (!open) return;
    const dismiss = (event) => {
      if (!root.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener('pointerdown', dismiss);
    return () => document.removeEventListener('pointerdown', dismiss);
  }, [open]);

  function openMenu() {
    setIndex(Math.max(0, choices.indexOf(selected)));
    setQuery('');
    setOpen(true);
  }

  function pick(choice) {
    setOpen(false);
    onChange(choice[0]);
    trigger.current.focus();
  }

  function keyMenu(event) {
    const { key } = event;
    if (key === 'Escape' && open) {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false);
      trigger.current.focus();
      return;
    }
    if (key === 'ArrowDown' || key === 'ArrowUp') {
      event.preventDefault();
      if (!open) openMenu();
      else if (matches.length) setIndex((index + (key === 'ArrowDown' ? 1 : -1) + matches.length) % matches.length);
    }
    if (key === 'Enter' && open && matches[index]) {
      event.preventDefault();
      pick(matches[index]);
    }
  }

  return <div className={`menu-select ${compact ? 'compact' : ''}`} ref={root}
    onBlur={(event) => { if (!event.currentTarget.contains(event.relatedTarget)) setOpen(false); }} onKeyDown={keyMenu}>
    <span id={labelId} className="menu-label">{label}</span>
    <button type="button" className="menu-trigger" ref={trigger} aria-labelledby={`${labelId} ${uid}-value`} aria-haspopup="listbox"
      aria-expanded={open} aria-controls={open ? listId : undefined} aria-activedescendant={!searchable ? activeId : undefined}
      role={searchable ? undefined : 'combobox'} onClick={() => open ? setOpen(false) : openMenu()}>
      <span id={`${uid}-value`}>{selected?.[1] ?? placeholder}</span><Icon name="chevron" size={13} />
    </button>
    {open && <div className="menu-dropdown">
      {searchable && <input className="menu-search" ref={search} role="combobox" aria-label="Tìm tên hoặc mã trạm" aria-expanded="true" aria-controls={listId}
        aria-autocomplete="list" aria-activedescendant={activeId} placeholder="Tên hoặc mã trạm" value={query}
        onChange={(event) => { setQuery(event.target.value); setIndex(0); }} />}
      <ul className="menu-options" id={listId} role="listbox" aria-labelledby={labelId}>
        {matches.map((choice, i) => <li key={choice[0]} id={`${listId}-${i}`} ref={i === index ? option : null} role="option"
          aria-selected={String(choice[0]) === String(value)} data-highlighted={i === index}
          onPointerMove={() => setIndex(i)} onMouseDown={(event) => event.preventDefault()} onClick={() => pick(choice)}>
          <span>{choice[1]}</span>{searchable && <small>{choice[0]}</small>}
        </li>)}
      </ul>
      {!matches.length && <p className="menu-empty" role="status">Không tìm thấy trạm</p>}
    </div>}
  </div>;
}
