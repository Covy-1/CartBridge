import { useEffect, useState, useSyncExternalStore } from "react";
import { CommerceClient } from "../lib/commerceClient";
import { API_BASE, useIdentity } from "../identity";

export function useCommerceAgent() {
  const identity = useIdentity();
  const [client] = useState(() => {
    let storage: Storage | undefined;
    if (identity.mode === "demo") {
      try {
        storage = window.localStorage;
      } catch {
        /* 存储受限时使用内存。 */
      }
    }
    const base = identity.mode === "demo" ? API_BASE : "";
    return new CommerceClient({ url: `${base}/commerce/ag-ui/run`, storage,
      buyerId: identity.buyerId, fetch: identity.fetch });
  });
  const snapshot = useSyncExternalStore(client.subscribe, client.getSnapshot);
  useEffect(() => { void client.initialize(); return () => client.detach(); }, [client]);
  useEffect(() => {
    void client.refreshConfirmations();
  }, [client, snapshot.sessionId, snapshot.topicId]);
  useEffect(() => {
    void client.refreshSkills();
  }, [client, snapshot.sessionId]);
  return {
    ...snapshot,
    submit: client.submit,
    submitForm: client.submitForm,
    resolveToolApproval: client.resolveToolApproval,
    stop: client.stop,
    reset: client.reset,
    setSession: client.setSession,
    setTopic: client.setTopic,
    createTopic: client.createTopic,
    refreshTopics: client.refreshTopics,
    loadOlderHistory: client.loadOlderHistory,
    prepareOrder: client.prepareOrder,
    prepareCancel: client.prepareCancel,
    resolveConfirmation: client.resolveConfirmation,
    refreshConfirmations: client.refreshConfirmations,
    refreshSkills: client.refreshSkills,
    workspaceRequest: client.workspaceRequest,
    resume: client.resume,
  };
}
