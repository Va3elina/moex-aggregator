/**
 * useMobileTabs — закреплённые вкладки нижней панели + текущая подсказка.
 * Перечитывает хранилище при изменении в этой вкладке (TABS_CHANGED_EVENT)
 * и в других (storage — в т.ч. когда settingsSync подтянул выбор с другого
 * устройства).
 */
import { useCallback, useEffect, useState } from 'react';
import {
  readPinned, getSuggestion, TABS_CHANGED_EVENT, type TabSuggestion,
} from '../config/mobileTabs';

export function useMobileTabs(): { pinned: string[]; suggestion: TabSuggestion | null } {
  const read = useCallback(() => {
    const pinned = readPinned();
    return { pinned, suggestion: getSuggestion(pinned) };
  }, []);
  const [state, setState] = useState(read);

  useEffect(() => {
    const update = () => setState(read());
    window.addEventListener(TABS_CHANGED_EVENT, update);
    window.addEventListener('storage', update);
    return () => {
      window.removeEventListener(TABS_CHANGED_EVENT, update);
      window.removeEventListener('storage', update);
    };
  }, [read]);

  return state;
}
