import { BrowserRouter, Navigate, Route, Routes } from "react-router-dom";
import { Layout } from "@/components/Layout";
import { EnvConfig } from "@/pages/EnvConfig";
import { TestUi } from "@/pages/TestUi";

export default function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<Layout />}>
          <Route index element={<Navigate to="/envs" replace />} />
          <Route path="envs" element={<EnvConfig />} />
          <Route path="live" element={<TestUi />} />
        </Route>
      </Routes>
    </BrowserRouter>
  );
}
