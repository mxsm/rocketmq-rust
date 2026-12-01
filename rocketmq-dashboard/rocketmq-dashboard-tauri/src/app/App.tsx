import { useTranslation } from '../i18n';
import { DocumentLanguage } from '../i18n/LanguageSelect';
import { AppProvider, useAppStore } from '../stores/app.store';
import { MainLayout } from './layout/MainLayout';
import { Login } from '../pages/Login';
import { AppRouter } from './router/AppRouter';
import { useSessionBootstrap } from '../features/auth/hooks/useSessionBootstrap';

const AppContent = () => {
    const t = useTranslation();
  const { isBootstrappingAuth, isLoggedIn, mustChangePassword } = useAppStore();
  useSessionBootstrap();

  if (isBootstrappingAuth) {
    return (
      <div className="ops-auth-layout">
        <div className="ops-auth-restoring" role="status">
          <p>{t('Restoring session')}</p>
        </div>
      </div>
    );
  }

  if (!isLoggedIn || mustChangePassword) {
    return <Login />;
  }

  return (
    <MainLayout>
       <AppRouter />
    </MainLayout>
  );
};

export default function App() {
  return (
    <AppProvider>
      <DocumentLanguage />
      <AppContent />
    </AppProvider>
  );
}
