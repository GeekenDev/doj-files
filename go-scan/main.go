package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultWorkers    = 30
	defaultForwardURL = "http://localhost:8080/api/forward"
	defaultForwardKey = "my-auth-key-1"
	forwardAttempts   = 2
	pragmaHeader      = "akamai-x-cache-on, akamai-x-cache-remote-on, akamai-x-check-cacheable, akamai-x-get-cache-key, akamai-x-get-true-cache-key, akamai-x-get-extracted-values, akamai-x-get-nonces, akamai-x-serial-no, akamai-x-get-ssl-client-session-id, akamai-x-get-cache-tags"
	acceptHeader      = "application/pdf"
	cookieHeader      = "_ga=GA1.1.362349105.1771549226; nmstat=8f38d342-59d1-09e8-87cf-7b85259db154; justiceGovAgeVerified=true; _ga_CSLL4ZEK4L=GS2.1.s1771882917$o33$g1$t1771882934$j43$l0$h0; ak_bmsc=BF762224C66CF839AAC2FA159BB3A2C0~000000000000000000000000000000~YAAQBzsyF0TTJn6cAQAA5r99jB5F1ebeKOy0LN1906e5uOZ4Ao98+uff4psZybiTYQTcB7TTSgpowtLB6F9CASHMSydiQcvG/Im/6Wxkn21Os4aH2bKErWOacSLhSANP0BiZ2ENwv+XjLbdp94s3jbovwp7fyikysWWfNOn4CQAcO1eJ+TBkZzMZkvKAkOjnh8woIMt8W9RAGsM3gGEspD0karqD3O+VPi1SN1OHGeTweJZUqjsmAptUdAzpwGpOpx+gRdkkJ6V+squ68GGgMOPkuUcamkkyO7acruB7iC4Rdk2XD/W2XO75ISrTUEVdbeWrs/AFwqeqdWtzlbi+rGfn5bS2Aq5zRqa9nZFo4FCV6qqNsjaJduPMucu60q5P3ywbR3JKso+kMXhDUtpsa+/RhfAQTcq1eDslxxbZGfAKJYAskgAbj5hFnxv80UyGvuN35R+RApS75EuKmaMKfHt0XhIcM0Ofn3AOcEVd4fxJk/LMfBXD82w+LMnlXas=; QueueITAccepted-SDFrts345E-V3_usdojfiles=EventId%3Dusdojfiles%26RedirectType%3Dsafetynet%26IssueTime%3D1771883588%26Hash%3Dbf48ea1d927de31459846b9bb87ba5cb98e77506d9baa55cd452e727a038ddc7"
)

var (
	listPattern = regexp.MustCompile(`^VOL(\d{5})_efta_filenames\.txt$`)
	eftaPattern = regexp.MustCompile(`(?i)(EFTA\d{8})`)
)

type dataset struct {
	Name     string
	Number   int
	FilePath string
}

type target struct {
	Dataset dataset
	EFTA    string
}

type result struct {
	Dataset     string
	EFTA        string
	URL         string
	RespStatus  string
	HTTPStatus  string
	ContentType string
	SHA256      string
	Error       string
}

type scannerConfig struct {
	Workers    int
	ForwardURL string
	ForwardKey string
	HTTPClient *http.Client
}

func main() {
	workersDefault := parseIntOrDefault(os.Getenv("EFTA_WORKERS"), defaultWorkers)
	forwardURLDefault := firstNonEmpty(os.Getenv("FORWARD_API_URL"), defaultForwardURL)
	forwardKeyDefault := firstNonEmpty(os.Getenv("FORWARD_API_KEY"), defaultForwardKey)

	optDirFlag := flag.String("opt-dir", "", "path to directory containing VOLxxxxx_efta_filenames.txt files")
	outputDirFlag := flag.String("output-dir", filepath.Join("go-scan", "output"), "directory where timestamped output file is written")
	datasetsFlag := flag.String("datasets", "", "comma-separated datasets (e.g. VOL00001,VOL00009) or indices (e.g. 1,2)")
	workersFlag := flag.Int("workers", workersDefault, "number of concurrent workers")
	forwardURLFlag := flag.String("forward-url", forwardURLDefault, "forward API URL")
	forwardKeyFlag := flag.String("forward-key", forwardKeyDefault, "forward API key")
	resumeFlag := flag.Bool("resume", false, "resume from the latest scan_results_*.tsv in output-dir by skipping already processed rows")
	rescan404FromFlag := flag.String("rescan-404-from", "", "path to an existing scan_results TSV; only rows with response_status=404 not-found are re-scanned")
	flag.Parse()

	if *workersFlag < 1 {
		fatalf("workers must be >= 1, got %d", *workersFlag)
	}

	if *rescan404FromFlag != "" && *resumeFlag {
		fatalf("--resume cannot be combined with --rescan-404-from")
	}

	var (
		selected []dataset
		targets  []target
		err      error
	)

	if strings.TrimSpace(*rescan404FromFlag) != "" {
		targets, selected, err = load404TargetsFromScan(*rescan404FromFlag)
		if err != nil {
			fatalf("failed to load 404 targets from existing scan: %v", err)
		}
		if len(targets) == 0 {
			fatalf("no rows with response_status=404 not-found found in %s", *rescan404FromFlag)
		}
	} else {
		optDir, err := resolveOptDir(*optDirFlag)
		if err != nil {
			fatalf("%v", err)
		}

		datasets, err := discoverDatasets(optDir)
		if err != nil {
			fatalf("failed to discover datasets: %v", err)
		}
		if len(datasets) == 0 {
			fatalf("no dataset list files found in %s", optDir)
		}

		selected, err = selectDatasets(datasets, *datasetsFlag)
		if err != nil {
			fatalf("dataset selection failed: %v", err)
		}
		if len(selected) == 0 {
			fatalf("no datasets selected")
		}

		targets, err = loadTargets(selected)
		if err != nil {
			fatalf("failed to load dataset targets: %v", err)
		}
		if len(targets) == 0 {
			fatalf("no valid EFTA ids found in selected datasets")
		}
	}

	if err := os.MkdirAll(*outputDirFlag, 0o755); err != nil {
		fatalf("failed to create output dir: %v", err)
	}
	resumeSourcePath := ""

	if *resumeFlag {
		completedKeys, sourcePath, err := loadCompletedFromLatestScan(*outputDirFlag)
		if err != nil {
			fatalf("resume failed: %v", err)
		}
		if sourcePath != "" {
			before := len(targets)
			targets = filterPendingTargets(targets, completedKeys)
			resumeSourcePath = sourcePath
			fmt.Printf("Resume mode: source=%s, skipped=%d, pending=%d\n", sourcePath, before-len(targets), len(targets))
		} else {
			fmt.Println("Resume mode: no prior scan_results_*.tsv found; starting fresh")
		}
		if len(targets) == 0 {
			fatalf("no pending targets left after resume filtering")
		}
	}

	runTS := time.Now().UTC()
	stamp := runTS.Format("2006-01-02T15-04-05Z")
	outputPath := filepath.Join(*outputDirFlag, fmt.Sprintf("scan_results_%s.tsv", stamp))
	appendToExisting := false
	if *resumeFlag && resumeSourcePath != "" {
		outputPath = resumeSourcePath
		appendToExisting = true
	}

	var outFile *os.File
	if appendToExisting {
		outFile, err = os.OpenFile(outputPath, os.O_APPEND|os.O_RDWR, 0o644)
	} else {
		outFile, err = os.Create(outputPath)
	}
	if err != nil {
		fatalf("failed to create output file: %v", err)
	}
	defer outFile.Close()
	if appendToExisting {
		if err := ensureTrailingNewline(outFile); err != nil {
			fatalf("failed preparing resume output file: %v", err)
		}
	}

	if !appendToExisting {
		if err := writeHeader(outFile, runTS, *workersFlag, *forwardURLFlag, selected); err != nil {
			fatalf("failed writing output header: %v", err)
		}
	}

	cfg := scannerConfig{
		Workers:    *workersFlag,
		ForwardURL: *forwardURLFlag,
		ForwardKey: *forwardKeyFlag,
		HTTPClient: &http.Client{Timeout: 60 * time.Second},
	}

	fmt.Printf("Starting scan: datasets=%d, targets=%d, workers=%d\n", len(selected), len(targets), cfg.Workers)
	if err := runScan(cfg, targets, outFile); err != nil {
		fatalf("scan failed: %v", err)
	}

	fmt.Printf("Done. Output file: %s\n", outputPath)
}

func resolveOptDir(optDirFlag string) (string, error) {
	candidates := []string{}
	if optDirFlag != "" {
		candidates = append(candidates, optDirFlag)
	}
	candidates = append(candidates, filepath.Join(".", "opt"), filepath.Join("..", "opt"), filepath.Join("..", "..", "opt"))
	for _, candidate := range candidates {
		if candidate == "" {
			continue
		}
		info, err := os.Stat(candidate)
		if err != nil {
			continue
		}
		if info.IsDir() {
			return candidate, nil
		}
	}
	return "", errors.New("could not find opt directory; pass --opt-dir explicitly")
}

func discoverDatasets(optDir string) ([]dataset, error) {
	entries, err := os.ReadDir(optDir)
	if err != nil {
		return nil, err
	}

	var out []dataset
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		match := listPattern.FindStringSubmatch(entry.Name())
		if len(match) != 2 {
			continue
		}
		num, err := strconv.Atoi(match[1])
		if err != nil {
			continue
		}
		out = append(out, dataset{
			Name:     fmt.Sprintf("VOL%05d", num),
			Number:   num,
			FilePath: filepath.Join(optDir, entry.Name()),
		})
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].Number < out[j].Number
	})
	return out, nil
}

func selectDatasets(all []dataset, datasetsFlag string) ([]dataset, error) {
	if strings.TrimSpace(datasetsFlag) != "" {
		return parseDatasetSelection(all, datasetsFlag)
	}

	fmt.Println("Available datasets:")
	for i, ds := range all {
		fmt.Printf("%2d) %s (%s)\n", i+1, ds.Name, ds.FilePath)
	}
	fmt.Print("Select dataset(s) to scan (comma-separated numbers/names, or 'all'): ")

	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return parseDatasetSelection(all, line)
}

func parseDatasetSelection(all []dataset, raw string) ([]dataset, error) {
	parts := splitCSV(raw)
	if len(parts) == 0 {
		return nil, errors.New("empty selection")
	}
	if len(parts) == 1 && strings.EqualFold(parts[0], "all") {
		return append([]dataset{}, all...), nil
	}

	byName := make(map[string]dataset, len(all))
	for _, ds := range all {
		byName[strings.ToUpper(ds.Name)] = ds
	}

	selected := make([]dataset, 0, len(parts))
	seen := map[string]struct{}{}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		if idx, err := strconv.Atoi(part); err == nil {
			if idx < 1 || idx > len(all) {
				return nil, fmt.Errorf("index out of range: %d", idx)
			}
			ds := all[idx-1]
			if _, ok := seen[ds.Name]; ok {
				continue
			}
			seen[ds.Name] = struct{}{}
			selected = append(selected, ds)
			continue
		}

		name := strings.ToUpper(part)
		if strings.HasPrefix(name, "VOL") && len(name) == 8 {
			if ds, ok := byName[name]; ok {
				if _, exists := seen[ds.Name]; !exists {
					seen[ds.Name] = struct{}{}
					selected = append(selected, ds)
				}
				continue
			}
		}
		return nil, fmt.Errorf("unknown dataset selection: %s", part)
	}

	sort.Slice(selected, func(i, j int) bool {
		return selected[i].Number < selected[j].Number
	})
	return selected, nil
}

func loadTargets(selected []dataset) ([]target, error) {
	targets := []target{}
	seen := map[string]struct{}{}

	for _, ds := range selected {
		raw, err := os.ReadFile(ds.FilePath)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", ds.FilePath, err)
		}
		lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			match := eftaPattern.FindStringSubmatch(line)
			if len(match) != 2 {
				continue
			}
			efta := strings.ToUpper(match[1])
			uniqueKey := ds.Name + "|" + efta
			if _, ok := seen[uniqueKey]; ok {
				continue
			}
			seen[uniqueKey] = struct{}{}
			targets = append(targets, target{Dataset: ds, EFTA: efta})
		}
	}

	return targets, nil
}

func load404TargetsFromScan(scanPath string) ([]target, []dataset, error) {
	raw, err := os.ReadFile(scanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read %s: %w", scanPath, err)
	}

	lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
	targets := make([]target, 0, 256)
	targetSeen := map[string]struct{}{}
	datasetMap := map[string]dataset{}

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "dataset\t") {
			continue
		}

		fields := strings.Split(line, "\t")
		if len(fields) < 4 {
			continue
		}

		dsName := strings.ToUpper(strings.TrimSpace(fields[0]))
		efta := strings.ToUpper(strings.TrimSpace(fields[1]))
		respStatus := strings.TrimSpace(fields[3])
		if respStatus != "404 not-found" {
			continue
		}
		if !strings.HasPrefix(dsName, "VOL") || len(dsName) != 8 {
			continue
		}
		if len(eftaPattern.FindStringSubmatch(efta)) != 2 {
			continue
		}

		dsNum, err := strconv.Atoi(dsName[3:])
		if err != nil {
			continue
		}
		ds := dataset{Name: dsName, Number: dsNum}
		datasetMap[dsName] = ds

		key := dsName + "|" + efta
		if _, exists := targetSeen[key]; exists {
			continue
		}
		targetSeen[key] = struct{}{}
		targets = append(targets, target{Dataset: ds, EFTA: efta})
	}

	selected := make([]dataset, 0, len(datasetMap))
	for _, ds := range datasetMap {
		selected = append(selected, ds)
	}
	sort.Slice(selected, func(i, j int) bool {
		return selected[i].Number < selected[j].Number
	})

	return targets, selected, nil
}

func loadCompletedFromLatestScan(outputDir string) (map[string]struct{}, string, error) {
	entries, err := os.ReadDir(outputDir)
	if err != nil {
		return nil, "", err
	}

	var latestPath string
	var latestMod time.Time
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "scan_results_") || !strings.HasSuffix(name, ".tsv") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if latestPath == "" || info.ModTime().After(latestMod) {
			latestPath = filepath.Join(outputDir, name)
			latestMod = info.ModTime()
		}
	}

	completed := map[string]struct{}{}
	if latestPath == "" {
		return completed, "", nil
	}

	raw, err := os.ReadFile(latestPath)
	if err != nil {
		return nil, "", fmt.Errorf("read latest scan file %s: %w", latestPath, err)
	}
	lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "dataset\t") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) < 2 {
			continue
		}
		ds := strings.TrimSpace(fields[0])
		efta := strings.ToUpper(strings.TrimSpace(fields[1]))
		if ds == "" || len(eftaPattern.FindStringSubmatch(efta)) != 2 {
			continue
		}
		completed[ds+"|"+efta] = struct{}{}
	}

	return completed, latestPath, nil
}

func filterPendingTargets(all []target, completed map[string]struct{}) []target {
	if len(completed) == 0 {
		return all
	}
	out := make([]target, 0, len(all))
	for _, t := range all {
		key := t.Dataset.Name + "|" + t.EFTA
		if _, ok := completed[key]; ok {
			continue
		}
		out = append(out, t)
	}
	return out
}

func writeHeader(w io.Writer, runTS time.Time, workers int, forwardURL string, selected []dataset) error {
	datasetNames := make([]string, 0, len(selected))
	for _, ds := range selected {
		datasetNames = append(datasetNames, ds.Name)
	}

	lines := []string{
		fmt.Sprintf("# run_timestamp_utc=%s", runTS.Format(time.RFC3339)),
		fmt.Sprintf("# workers=%d", workers),
		fmt.Sprintf("# forward_api_url=%s", forwardURL),
		fmt.Sprintf("# datasets=%s", strings.Join(datasetNames, ",")),
		"dataset\tefta_number\trequest_url\tresponse_status\thttp_status\tcontent_type\tsha256\terror",
	}
	for _, line := range lines {
		if _, err := io.WriteString(w, line+"\n"); err != nil {
			return err
		}
	}
	return nil
}

func runScan(cfg scannerConfig, targets []target, output io.Writer) error {
	jobs := make(chan target)
	results := make(chan result, cfg.Workers*2)

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				results <- scanTarget(cfg, t)
			}
		}()
	}

	go func() {
		for _, t := range targets {
			jobs <- t
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()

	var processed int64
	total := int64(len(targets))
	for r := range results {
		if err := writeResult(output, r); err != nil {
			return err
		}
		current := atomic.AddInt64(&processed, 1)
		if current%100 == 0 || current == total {
			fmt.Printf("Progress: %d/%d\n", current, total)
		}
	}
	return nil
}

func writeResult(w io.Writer, r result) error {
	line := strings.Join([]string{
		escapeField(r.Dataset),
		escapeField(r.EFTA),
		escapeField(r.URL),
		escapeField(r.RespStatus),
		escapeField(r.HTTPStatus),
		escapeField(r.ContentType),
		escapeField(r.SHA256),
		escapeField(r.Error),
	}, "\t")
	_, err := io.WriteString(w, line+"\n")
	return err
}

func ensureTrailingNewline(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		return nil
	}

	if _, err := f.Seek(-1, io.SeekEnd); err != nil {
		return err
	}
	last := []byte{0}
	if _, err := f.Read(last); err != nil {
		return err
	}
	if last[0] != '\n' {
		if _, err := f.WriteString("\n"); err != nil {
			return err
		}
	}
	_, err = f.Seek(0, io.SeekEnd)
	return err
}

func escapeField(v string) string {
	v = strings.ReplaceAll(v, "\t", " ")
	v = strings.ReplaceAll(v, "\n", " ")
	v = strings.ReplaceAll(v, "\r", " ")
	return v
}

func scanTarget(cfg scannerConfig, t target) result {
	requestURL := fmt.Sprintf(
		"https://akamai-staging.justice.gov/epstein/files/DataSet%%20%d/%s.pdf",
		t.Dataset.Number,
		t.EFTA,
	)
	out := result{
		Dataset: t.Dataset.Name,
		EFTA:    t.EFTA,
		URL:     requestURL,
	}

	statusLabel := "error"
	httpStatus := ""
	contentType := ""
	sha := ""
	errText := ""

	body, respStatusCode, err := forwardRequestWithRetry(cfg, requestURL, forwardAttempts)

	if err != nil {
		errText = compactErr(err)
		statusLabel = "error:" + errText
		out.RespStatus = statusLabel
		out.Error = errText
		return out
	}

	status, hasStatus := extractStatus(body)
	forwardErr := extractForwardError(body)
	if forwardErr != "" {
		errText = forwardErr
	}
	headers := extractHeaders(body)
	contentType = strings.ToLower(headerValue(headers, "content-type"))
	if hasStatus {
		httpStatus = strconv.Itoa(status)
		if isAkamaiBlocked(status, contentType, headers, body, forwardErr) {
			statusLabel = "AKAMAI-BLOCKED"
		} else {
			statusLabel = classifyResponse(status, contentType)
		}
		if status == 200 && strings.Contains(contentType, "application/pdf") {
			pdfBody := extractBodyBuffer(body)
			if len(pdfBody) > 0 {
				sum := sha256.Sum256(pdfBody)
				sha = hex.EncodeToString(sum[:])
			}
		}
	} else {
		statusLabel = fmt.Sprintf("forward-http-%d", respStatusCode)
		httpStatus = strconv.Itoa(respStatusCode)
	}

	out.RespStatus = statusLabel
	out.HTTPStatus = httpStatus
	out.ContentType = contentType
	out.SHA256 = sha
	out.Error = errText
	return out
}
func forwardRequest(cfg scannerConfig, requestURL string) (map[string]any, int, error) {
	payload := map[string]any{
		"tlsClientIdentifier": "chrome_105",
		"requestUrl":          requestURL,
		"requestMethod":       "GET",
		"sessionId":           "my-custom-sessionid",
		"isByteResponse":      true,
		"headers": map[string]any{
			"Pragma": pragmaHeader,
			"Accept": acceptHeader,
			"Cookie": cookieHeader,
		},
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, cfg.ForwardURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", cfg.ForwardKey)

	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)

	if err != nil {
		return nil, resp.StatusCode, err
	}
	parsed := map[string]any{}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("invalid JSON from forward API (status=%d): %w", resp.StatusCode, err)
	}
	return parsed, resp.StatusCode, nil
}

func forwardRequestWithRetry(cfg scannerConfig, requestURL string, attempts int) (map[string]any, int, error) {
	if attempts < 1 {
		attempts = 1
	}

	var (
		body           map[string]any
		respStatusCode int
		err            error
	)

	for i := 0; i < attempts; i++ {
		body, respStatusCode, err = forwardRequest(cfg, requestURL)
		if err != nil {
			if i+1 < attempts && isRetryableTransportError(err) {
				time.Sleep(retryDelay(i))
				continue
			}
			return nil, 0, err
		}
		if i+1 < attempts && shouldRetryForwardResponse(respStatusCode, body) {
			time.Sleep(retryDelay(i))
			continue
		}
		return body, respStatusCode, nil
	}

	return body, respStatusCode, err
}

func extractStatus(data map[string]any) (int, bool) {
	for _, val := range []any{
		mapGet(data, "responseStatus"),
		mapGet(data, "statusCode"),
		mapGet(data, "status"),
		nestedGet(data, "response", "status"),
		nestedGet(data, "response", "statusCode"),
		nestedGet(data, "result", "status"),
		nestedGet(data, "result", "statusCode"),
	} {
		if num, ok := parseIntAny(val); ok {
			return num, true
		}
	}
	return 0, false
}

func extractHeaders(data map[string]any) map[string]any {
	for _, val := range []any{
		mapGet(data, "responseHeaders"),
		mapGet(data, "headers"),
		nestedGet(data, "response", "headers"),
		nestedGet(data, "result", "headers"),
	} {
		if m, ok := val.(map[string]any); ok {
			return m
		}
	}
	return map[string]any{}
}

func headerValue(headers map[string]any, key string) string {
	target := strings.ToLower(key)
	for k, v := range headers {
		if strings.ToLower(k) != target {
			continue
		}
		switch vv := v.(type) {
		case string:
			return vv
		case []any:
			if len(vv) > 0 {
				return fmt.Sprintf("%v", vv[0])
			}
		default:
			return fmt.Sprintf("%v", vv)
		}
	}
	return ""
}

func extractBodyBuffer(data map[string]any) []byte {
	nodes := []map[string]any{
		data,
		toMap(mapGet(data, "response")),
		toMap(mapGet(data, "result")),
	}

	for _, node := range nodes {
		if len(node) == 0 {
			continue
		}

		if bodyB64, ok := mapGet(node, "responseBodyBase64").(string); ok && bodyB64 != "" {
			if decoded, err := base64.StdEncoding.DecodeString(bodyB64); err == nil {
				return decoded
			}
		}
		if bodyB64, ok := mapGet(node, "bodyBase64").(string); ok && bodyB64 != "" {
			if decoded, err := base64.StdEncoding.DecodeString(bodyB64); err == nil {
				return decoded
			}
		}

		body := mapGet(node, "body")
		switch b := body.(type) {
		case string:
			dataURIMatch := regexp.MustCompile(`(?i)^data:.*?;base64,(.*)$`).FindStringSubmatch(b)
			if len(dataURIMatch) == 2 {
				if decoded, err := base64.StdEncoding.DecodeString(dataURIMatch[1]); err == nil {
					return decoded
				}
			}
			if hasReplacementRune(b) {
				return nil
			}
			if isTruthy(mapGet(node, "bodyIsBase64")) || isTruthy(mapGet(node, "isBase64")) || isTruthy(mapGet(node, "base64Encoded")) {
				if decoded, err := base64.StdEncoding.DecodeString(b); err == nil {
					return decoded
				}
			}
			if b != "" {
				return []byte(b)
			}
		case []any:
			if len(b) == 0 {
				continue
			}
			buf := make([]byte, 0, len(b))
			ok := true
			for _, item := range b {
				n, valid := parseIntAny(item)
				if !valid || n < 0 || n > 255 {
					ok = false
					break
				}
				buf = append(buf, byte(n))
			}
			if ok && len(buf) > 0 {
				return buf
			}
		}
	}
	return nil
}

func extractForwardError(data map[string]any) string {
	for _, val := range []any{
		mapGet(data, "error"),
		mapGet(data, "message"),
		mapGet(data, "detail"),
		mapGet(data, "reason"),
		nestedGet(data, "response", "error"),
		nestedGet(data, "response", "message"),
		nestedGet(data, "result", "error"),
		nestedGet(data, "result", "message"),
	} {
		if s := strings.TrimSpace(fmt.Sprintf("%v", val)); s != "" && s != "<nil>" {
			return compactErr(errors.New(s))
		}
	}
	return ""
}

func shouldRetryForwardResponse(respStatusCode int, body map[string]any) bool {
	if respStatusCode >= 500 {
		return true
	}

	status, hasStatus := extractStatus(body)
	if hasStatus && (status >= 500 || status == 429) {
		return true
	}

	contentType := strings.ToLower(headerValue(extractHeaders(body), "content-type"))
	if hasStatus && status == 404 && strings.Contains(contentType, "text/html") {
		return true
	}

	errText := strings.ToLower(extractForwardError(body))
	return strings.Contains(errText, "context deadline exceeded") || strings.Contains(errText, "timeout")
}

func isRetryableTransportError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(compactErr(err))
	return strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "temporary") ||
		strings.Contains(msg, "eof")
}

func retryDelay(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	return time.Duration(300*(1<<attempt)) * time.Millisecond
}

func isAkamaiBlocked(status int, contentType string, headers map[string]any, body map[string]any, forwardErr string) bool {
	// Akamai deny pages are commonly HTML with 401/403 and explicit access-denied markers.
	if status != 401 && status != 403 {
		// Also allow status-agnostic detection from headers/body/error below.
	}

	if hasAkamaiHeader(headers) && (status == 401 || status == 403 || strings.Contains(contentType, "text/html")) {
		return true
	}

	blob := strings.ToLower(strings.Join([]string{
		forwardErr,
		extractBodyText(body),
	}, " "))
	if blob == "" {
		return false
	}

	blockMarkers := []string{
		"access denied",
		"you don't have permission to access",
		"request could not be satisfied",
		"reference #",
		"akamai",
		"ghosterror",
		"generated by cloudfront",
		"bot manager",
		"denied by security policy",
	}
	for _, marker := range blockMarkers {
		if strings.Contains(blob, marker) {
			return true
		}
	}
	return false
}

func hasAkamaiHeader(headers map[string]any) bool {
	if len(headers) == 0 {
		return false
	}
	for k, v := range headers {
		lk := strings.ToLower(strings.TrimSpace(k))
		lv := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", v)))
		if strings.Contains(lk, "akamai") {
			return true
		}
		if lk == "server" && strings.Contains(lv, "akamai") {
			return true
		}
		if strings.HasPrefix(lk, "x-akamai-") || strings.HasPrefix(lk, "akamai-") {
			return true
		}
	}
	return false
}

func extractBodyText(body map[string]any) string {
	buf := extractBodyBuffer(body)
	if len(buf) == 0 {
		return ""
	}
	limit := len(buf)
	if limit > 8192 {
		limit = 8192
	}
	return strings.ToLower(string(buf[:limit]))
}

func classifyResponse(status int, contentType string) string {
	switch status {
	case 200:
		if strings.Contains(contentType, "application/pdf") {
			return "200 ok-pdf"
		}
		if contentType != "" {
			return "200 ok-" + contentType
		}
		return "200 ok-unknown-content-type"
	case 404:
		return "404 not-found"
	case 403:
		return "403 forbidden"
	case 429:
		return "429 rate-limited"
	case 503:
		return "503 service-unavailable"
	default:
		return fmt.Sprintf("%d status-%d", status, status)
	}
}

func splitCSV(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	chunks := strings.Split(raw, ",")
	out := make([]string, 0, len(chunks))
	for _, c := range chunks {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		out = append(out, c)
	}
	return out
}

func parseIntOrDefault(raw string, fallback int) int {
	if v, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
		return v
	}
	return fallback
}

func parseIntAny(v any) (int, bool) {
	switch t := v.(type) {
	case nil:
		return 0, false
	case int:
		return t, true
	case int64:
		return int(t), true
	case float64:
		return int(t), true
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return 0, false
		}
		return int(n), true
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(t))
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func firstNonEmpty(v string, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

func mapGet(m map[string]any, key string) any {
	if m == nil {
		return nil
	}
	return m[key]
}

func nestedGet(m map[string]any, parent string, child string) any {
	parentMap, ok := mapGet(m, parent).(map[string]any)
	if !ok {
		return nil
	}
	return parentMap[child]
}

func toMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return map[string]any{}
}

func hasReplacementRune(s string) bool {
	return strings.ContainsRune(s, '\uFFFD')
}

func isTruthy(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		return strings.EqualFold(t, "true") || t == "1"
	case float64:
		return t != 0
	case int:
		return t != 0
	default:
		return false
	}
}

func compactErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	msg = strings.Join(strings.Fields(msg), " ")
	return msg
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "Error: "+format+"\n", args...)
	os.Exit(1)
}
