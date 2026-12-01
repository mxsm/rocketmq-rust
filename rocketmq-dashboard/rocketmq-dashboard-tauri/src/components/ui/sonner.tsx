"use client";

import { useTranslation } from "../../i18n";
import { useTheme } from "../../hooks/useTheme";
import { Toaster as Sonner, ToasterProps } from "sonner@2.0.3";

const Toaster = ({ toastOptions, ...props }: ToasterProps) => {
  const t = useTranslation();
  const { theme } = useTheme();

  return (
    <Sonner
      theme={theme as ToasterProps["theme"]}
      className="toaster group"
      containerAriaLabel={t("Notifications")}
      toastOptions={{ closeButtonAriaLabel: t("Close toast"), ...toastOptions }}
      style={
        {
          "--normal-bg": "var(--popover)",
          "--normal-text": "var(--popover-foreground)",
          "--normal-border": "var(--border)",
        } as React.CSSProperties
      }
      {...props}
    />
  );
};

export { Toaster };
