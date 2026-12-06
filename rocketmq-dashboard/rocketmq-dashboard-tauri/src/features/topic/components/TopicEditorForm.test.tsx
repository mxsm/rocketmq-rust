import { renderToStaticMarkup } from 'react-dom/server';
import { expect, it } from 'vitest';
import { createOperationController } from '../../../hooks/operationController';
import { TopicEditorForm } from './TopicEditorForm';

it('selects NORMAL and offers only writable message types when creating a Topic', () => {
    const controller = createOperationController(() => true);
    const owner = { controller, state: controller.getSnapshot(), contextChanged: false, busy: false, blocked: false };
    const targets = [{ clusterName: 'east', brokerNames: ['broker-a'] }];
    const html = renderToStaticMarkup(
        <TopicEditorForm action={{ kind: 'create', targets }} owner={owner} onClose={() => {}} />,
    );
    expect(html).toContain('<option selected="">NORMAL</option>');
    expect(html).not.toContain('>UNSPECIFIED</option>');
});
