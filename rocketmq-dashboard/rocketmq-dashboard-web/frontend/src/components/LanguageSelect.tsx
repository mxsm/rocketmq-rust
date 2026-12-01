import { Languages } from 'lucide-react';
import { selectLocale, t, useLocale } from '../i18n';

export default function LanguageSelect() {
  const locale = useLocale();
  return (
    <label className="language-select">
      <Languages size={15} aria-hidden="true" />
      <select aria-label={t('Language')} value={locale} onChange={(event) => selectLocale(event.target.value === 'zh-CN' ? 'zh-CN' : 'en')}>
        <option value="en" lang="en">English</option>
        <option value="zh-CN" lang="zh-CN">简体中文</option>
      </select>
    </label>
  );
}
