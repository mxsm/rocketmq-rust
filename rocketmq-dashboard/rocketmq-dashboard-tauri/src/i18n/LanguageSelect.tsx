import { useLayoutEffect } from 'react';
import { ChevronDown, Languages } from 'lucide-react';
import { setLocale, useLocale, useTranslation } from './index';

export function DocumentLanguage() {
    const language = useLocale();
    const t = useTranslation();
    useLayoutEffect(() => {
        document.documentElement.lang = language;
        document.title = t('RocketMQ-Rust Dashboard');
    }, [language, t]);
    return null;
}

export function LanguageSelect() {
    const language = useLocale();
    const t = useTranslation();
    return <label className="desktop-language">
        <Languages size={17} aria-hidden="true" />
        <select aria-label={t('Language')} value={language}
            onChange={event => setLocale(event.target.value === 'zh-CN' ? 'zh-CN' : 'en')}>
            <option lang="en" value="en">English</option>
            <option lang="zh-CN" value="zh-CN">简体中文</option>
        </select>
        <ChevronDown className="desktop-language-chevron" size={14} aria-hidden="true" />
    </label>;
}
