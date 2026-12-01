/**
 * FavoritesSignupModal — «Сохраните избранное».
 *
 * Глобальный слушатель (смонтирован в App внутри UpgradePromptProvider): гость
 * упёрся в лимит избранного (utils/favoritesSignupNudge → FAV_SIGNUP_EVENT) —
 * открываем общее окно апселла в режиме регистрации (signup): тот же вид, что
 * у окна подписки (решение владельца 2026-12-01 — все окна «перейти на тариф /
 * зарегистрироваться» в одном стиле). Сцена — components/tier/PreviewScene
 * ('favorites'), тексты — featurePreviews ('favorites').
 *
 * После регистрации/входа избранное из localStorage уезжает в аккаунт через
 * settingsSync (при входе в существующий аккаунт списки объединяются).
 * Цели Метрики (шлёт окно): favsignup_shown / _register / _login / _close.
 */
import { useEffect } from 'react';
import { useAuth } from '../../contexts/AuthContext';
import { useUpgradePrompt } from '../tier/UpgradeModal';
import { FAV_SIGNUP_EVENT } from '../../utils/favoritesSignupNudge';

export default function FavoritesSignupModal() {
    const { isAuthenticated } = useAuth();
    const { showUpgrade } = useUpgradePrompt();

    useEffect(() => {
        const onNudge = () => {
            if (isAuthenticated) return;
            showUpgrade({ tier: 'basic', indicator: 'favorites', signup: true });
        };
        window.addEventListener(FAV_SIGNUP_EVENT, onNudge);
        return () => window.removeEventListener(FAV_SIGNUP_EVENT, onNudge);
    }, [isAuthenticated, showUpgrade]);

    return null;
}
