import { useLocalizedSnapshot } from '../i18n/feedback';
import { useEffect, useMemo } from 'react';
import { createReadResource } from './readResource';

export function useReadResource<T>(loader: (() => Promise<T>) | null, fallback: string) {
    const resource = useMemo(() => createReadResource(loader, fallback), [loader, fallback]);
    const state = useLocalizedSnapshot(resource);
    useEffect(() => {
        void resource.read();
        return resource.invalidate;
    }, [resource]);
    return { ...state, read: resource.read };
}
