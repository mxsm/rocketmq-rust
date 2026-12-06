import account from './messages/account';
import acl from './messages/acl';
import audit from './messages/audit';
import auth from './messages/auth';
import cluster from './messages/cluster';
import common from './messages/common';
import consumer from './messages/consumer';
import dashboard from './messages/dashboard';
import dlq from './messages/dlq';
import message from './messages/message';
import messageTrace from './messages/message-trace';
import monitor from './messages/monitor';
import nameserver from './messages/nameserver';
import producer from './messages/producer';
import proxy from './messages/proxy';
import storage from './messages/storage';
import topic from './messages/topic';

// English source text is the default key. Context keys distinguish labels that share the same English text.
export const zhCN = {
    ...account, ...acl, ...audit, ...auth, ...cluster, ...common, ...consumer, ...dashboard, ...dlq, ...message, ...messageTrace, ...monitor, ...nameserver, ...producer, ...proxy, ...storage, ...topic,
};

export type MessageKey = keyof typeof zhCN;
