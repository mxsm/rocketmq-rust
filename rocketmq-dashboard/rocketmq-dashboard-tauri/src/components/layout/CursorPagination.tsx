import { useTranslation } from '../../i18n';
import React from 'react';
import { ChevronLeft, ChevronRight } from 'lucide-react';
import { Button } from '../ui/button';

interface CursorPaginationProps {
    page: number;
    hasPrevious: boolean;
    hasNext: boolean;
    pending?: boolean;
    onPrevious: () => void;
    onNext: () => void;
}

export function CursorPagination({
    page, hasPrevious, hasNext, pending = false, onPrevious, onNext,
}: CursorPaginationProps) {
    const t = useTranslation();
    return (
        <nav className="ops-cursor-pagination" aria-label={t('Result pages')}>
            <Button variant="outline" disabled={pending || !hasPrevious} onClick={onPrevious}>
                <ChevronLeft aria-hidden="true" />{t('Previous')}</Button>
            <span aria-current="page">{t('Page {page}', { page })}</span>
            <Button variant="outline" disabled={pending || !hasNext} onClick={onNext}>{t('Next')}<ChevronRight aria-hidden="true" />
            </Button>
        </nav>
    );
}
