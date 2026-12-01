import { toast } from 'sonner';
import { useLocale } from './index';
import { displayFeedback, type Feedback, type LocalMessage } from './feedback';

function ToastMessage({ feedback }: { feedback: LocalMessage }) {
    return <>{displayFeedback(feedback, useLocale())}</>;
}

export function showToast(kind: 'success' | 'error', feedback: Feedback) {
    toast[kind](typeof feedback === 'string' ? feedback : <ToastMessage feedback={feedback} />);
}
