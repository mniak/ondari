//go:build mage

// Tasks for developing and releasing every module of this repository.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/magefile/mage/mg"
	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
	modzip "golang.org/x/mod/zip"
)

const (
	repoModule    = "github.com/mniak/ondari"
	changelogFile = "CHANGELOG.md"
	unreleased    = "## Unreleased"
	coverageDir   = "coverage"
)

// Module is a Go module of the repository.
type Module struct {
	// Dir is the directory of the module, relative to the repository root
	// and with forward slashes, "." for the root module.
	Dir  string
	Path string
	// Requires lists the paths of the other modules of the repository that
	// this one requires.
	Requires []string
}

// Tag returns the tag of version for the module.
func (m Module) Tag(version string) string {
	if m.Dir == "." {
		return version
	}
	return m.Dir + "/" + version
}

// Work creates go.work with every module, to develop them together.
func Work() error {
	root, mods, err := repo()
	if err != nil {
		return err
	}
	args := []string{"work", "init"}
	if _, err := os.Stat(filepath.Join(root, "go.work")); err == nil {
		args = []string{"work", "use"}
	}
	for _, m := range mods {
		args = append(args, m.Dir)
	}
	return run(root, nil, "go", append(args, "magefiles")...)
}

// Vet runs go vet in every module.
func Vet() error {
	return eachModule(func(dir string, _ Module) error {
		return run(dir, nil, "go", "vet", "./...")
	})
}

// Test runs the tests of every module.
func Test() error {
	return eachModule(func(dir string, _ Module) error {
		return run(dir, nil, "go", "test", "./...")
	})
}

// Race runs the tests of every module with the race detector.
func Race() error {
	return eachModule(func(dir string, _ Module) error {
		return run(dir, nil, "go", "test", "-race", "./...")
	})
}

// Cover runs the tests of every module, writes their coverage profiles to
// the coverage directory and prints the coverage of each module.
func Cover() error {
	root, mods, err := repo()
	if err != nil {
		return err
	}
	out := filepath.Join(root, coverageDir)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	summary := []string{"| Module | Coverage |", "|--------|---------:|"}
	for _, m := range mods {
		dir := filepath.Join(root, filepath.FromSlash(m.Dir))
		pkgs, err := coveredPackages(dir)
		if err != nil {
			return err
		}
		name := strings.ReplaceAll(strings.TrimPrefix(m.Path, repoModule), "/", "-")
		profile := filepath.Join(out, "ondari"+name+".out")
		args := append([]string{"test", "-covermode=atomic", "-coverprofile=" + profile}, pkgs...)
		if err := run(dir, nil, "go", args...); err != nil {
			return err
		}
		report, err := output(dir, nil, "go", "tool", "cover", "-func="+profile)
		if err != nil {
			return err
		}
		lines := strings.Split(strings.TrimSpace(report), "\n")
		total := strings.Fields(lines[len(lines)-1])
		fmt.Printf("coverage of %s: %s\n", m.Path, total[len(total)-1])
		summary = append(summary, fmt.Sprintf("| `%s` | %s |", m.Path, total[len(total)-1]))
		if err := run(dir, nil, "go", "tool", "cover", "-html="+profile, "-o="+strings.TrimSuffix(profile, ".out")+".html"); err != nil {
			return err
		}
	}
	if file := os.Getenv("GITHUB_STEP_SUMMARY"); file != "" {
		f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = fmt.Fprintf(f, "## Coverage\n\n%s\n", strings.Join(summary, "\n"))
		return err
	}
	return nil
}

func coveredPackages(dir string) ([]string, error) {
	list, err := output(dir, nil, "go", "list", "./...")
	if err != nil {
		return nil, err
	}
	var pkgs []string
	for _, pkg := range strings.Fields(list) {
		if !strings.Contains(pkg+"/", "/examples/") {
			pkgs = append(pkgs, pkg)
		}
	}
	return pkgs, nil
}

// Fuzz runs every fuzz test of every module, each for FUZZTIME (10s by
// default).
func Fuzz() error {
	fuzztime := os.Getenv("FUZZTIME")
	if fuzztime == "" {
		fuzztime = "10s"
	}
	return eachModule(func(dir string, _ Module) error {
		list, err := output(dir, nil, "go", "test", "-list=^Fuzz", "./...")
		if err != nil {
			return err
		}
		var names []string
		scanner := bufio.NewScanner(strings.NewReader(list))
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			switch {
			case len(fields) == 1 && strings.HasPrefix(fields[0], "Fuzz"):
				names = append(names, fields[0])
			case len(fields) >= 2 && fields[0] == "ok":
				for _, name := range names {
					if err := run(dir, nil, "go", "test", "-run=^$", "-fuzz=^"+name+"$", "-fuzztime="+fuzztime, fields[1]); err != nil {
						return err
					}
				}
				names = nil
			}
		}
		return scanner.Err()
	})
}

// Tidy runs go mod tidy in every module, and in the one of the magefiles,
// outside the workspace, as their users build them.
func Tidy() error {
	err := eachModule(func(dir string, _ Module) error {
		return run(dir, []string{"GOWORK=off"}, "go", "mod", "tidy")
	})
	if err != nil {
		return err
	}
	root, _, err := repo()
	if err != nil {
		return err
	}
	return run(filepath.Join(root, "magefiles"), []string{"GOWORK=off"}, "go", "mod", "tidy")
}

func changelogSection(changelog, heading string) (string, bool) {
	_, rest, found := strings.Cut(changelog, "\n"+heading+"\n")
	if !found {
		return "", false
	}
	if i := strings.Index(rest, "\n## "); i >= 0 {
		rest = rest[:i]
	}
	return strings.TrimSpace(rest), true
}

// Release releases every module as version, such as v1.2.3. The Unreleased
// section of the changelog becomes the section of version, the modules of the
// repository that require each other are updated to require version, and
// every module is tagged on that single commit. Nothing is pushed: the command
// to push is printed at the end.
func Release(version string) error {
	if !semver.IsValid(version) || semver.Canonical(version) != version || semver.Build(version) != "" {
		return fmt.Errorf("version %q is not of the form vMAJOR.MINOR.PATCH", version)
	}
	root, mods, err := repo()
	if err != nil {
		return err
	}
	if status, err := output(root, nil, "git", "status", "--porcelain"); err != nil {
		return err
	} else if status != "" {
		return errors.New("the working tree has changes; commit or stash them first")
	}
	if branch, err := output(root, nil, "git", "branch", "--show-current"); err != nil {
		return err
	} else if branch != "main" {
		return fmt.Errorf("releases are made from main, not %q", branch)
	}
	remoteTags, err := output(root, nil, "git", "ls-remote", "--tags", "origin")
	if err != nil {
		return err
	}
	var tags []string
	for _, m := range mods {
		tag := m.Tag(version)
		if _, err := output(root, nil, "git", "rev-parse", "--quiet", "--verify", "refs/tags/"+tag); err == nil {
			return fmt.Errorf("tag %s already exists", tag)
		}
		if strings.Contains(remoteTags+"\n", "refs/tags/"+tag+"\n") {
			return fmt.Errorf("tag %s already exists in origin", tag)
		}
		tags = append(tags, tag)
	}
	mg.Deps(Test)

	start, err := output(root, nil, "git", "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	if err := release(root, mods, version); err != nil {
		if head, _ := output(root, nil, "git", "rev-parse", "HEAD"); head != start {
			fmt.Fprintf(os.Stderr, "the release commit was kept; to undo it, run: git reset --hard %s\n", start)
		}
		return err
	}
	for _, tag := range tags {
		if err := run(root, nil, "git", "tag", tag); err != nil {
			return err
		}
	}
	fmt.Printf("\nReleased %s. To publish it, run:\n\n  git push --atomic origin main %s\n\n", version, strings.Join(tags, " "))
	return nil
}

func release(root string, mods []Module, version string) error {
	file := filepath.Join(root, changelogFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	notes, ok := changelogSection(string(data), unreleased)
	if !ok || notes == "" {
		return fmt.Errorf("%s has no %q section with the changes of this release", changelogFile, unreleased)
	}
	data = bytes.Replace(data, []byte("\n"+unreleased+"\n"), []byte("\n## "+version+"\n"), 1)
	if err := os.WriteFile(file, data, 0o644); err != nil {
		return err
	}
	if err := run(root, nil, "git", "commit", "--quiet", "-m", "Release "+version, "--", changelogFile); err != nil {
		return err
	}

	// The modules that require other modules of the repository need the
	// go.sum lines of versions not published yet. Each module is served
	// from a local module proxy as soon as its content is final, and the
	// commit is amended as the modules that require it are updated. No
	// module changes once served, since a module never includes the
	// directory of another.
	tmp, err := os.MkdirTemp("", "ondari-release-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	proxyDir := filepath.Join(tmp, "proxy")
	modCache := filepath.Join(tmp, "modcache")
	defer func() { _ = run(root, []string{"GOMODCACHE=" + modCache}, "go", "clean", "-modcache") }()
	upstream, err := output(root, nil, "go", "env", "GOPROXY")
	if err != nil {
		return err
	}
	env := []string{
		"GOWORK=off",
		"GOMODCACHE=" + modCache,
		"GOPROXY=" + fileURL(proxyDir) + "," + upstream,
		"GONOPROXY=none",
		"GONOSUMDB=" + repoModule,
	}

	for _, m := range mods {
		dir := filepath.Join(root, filepath.FromSlash(m.Dir))
		if len(m.Requires) > 0 {
			// go get would look the module up by package path, which
			// fails once a shorter module path of the same version is in
			// the module cache.
			args := []string{"mod", "edit"}
			for _, req := range m.Requires {
				args = append(args, "-require="+req+"@"+version)
			}
			if err := run(dir, env, "go", args...); err != nil {
				return err
			}
			if err := run(dir, env, "go", "mod", "tidy"); err != nil {
				return err
			}
			if err := run(dir, env, "go", "build", "./..."); err != nil {
				return err
			}
			if err := run(root, nil, "git", "add", "--", path.Join(m.Dir, "go.mod"), path.Join(m.Dir, "go.sum")); err != nil {
				return err
			}
			if err := run(root, nil, "git", "commit", "--quiet", "--amend", "--no-edit"); err != nil {
				return err
			}
		}
		if err := serve(proxyDir, root, m, version); err != nil {
			return err
		}
	}
	return nil
}

func serve(proxyDir, root string, m Module, version string) error {
	escaped, err := module.EscapePath(m.Path)
	if err != nil {
		return err
	}
	dir := filepath.Join(proxyDir, filepath.FromSlash(escaped), "@v")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	subdir := ""
	if m.Dir != "." {
		subdir = m.Dir
	}
	zipFile, err := os.Create(filepath.Join(dir, version+".zip"))
	if err != nil {
		return err
	}
	defer zipFile.Close()
	if err := modzip.CreateFromVCS(zipFile, module.Version{Path: m.Path, Version: version}, root, "HEAD", subdir); err != nil {
		return fmt.Errorf("zip of %s: %w", m.Path, err)
	}
	gomod, err := output(root, nil, "git", "show", "HEAD:"+path.Join(m.Dir, "go.mod"))
	if err != nil {
		return err
	}
	info, err := json.Marshal(map[string]any{"Version": version, "Time": time.Now().UTC()})
	if err != nil {
		return err
	}
	for name, content := range map[string]string{
		version + ".mod":  gomod + "\n",
		version + ".info": string(info),
		"list":            version + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func fileURL(dir string) string {
	return "file:///" + strings.TrimPrefix(filepath.ToSlash(dir), "/")
}

func eachModule(fn func(dir string, m Module) error) error {
	root, mods, err := repo()
	if err != nil {
		return err
	}
	for _, m := range mods {
		if err := fn(filepath.Join(root, filepath.FromSlash(m.Dir)), m); err != nil {
			return fmt.Errorf("%s: %w", m.Path, err)
		}
	}
	return nil
}

// repo returns the root of the repository and its modules, each after the
// modules it requires.
func repo() (string, []Module, error) {
	root, err := output(".", nil, "git", "rev-parse", "--show-toplevel")
	if err != nil {
		return "", nil, err
	}
	var mods []Module
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if p != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "magefiles" || name == coverageDir) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() != "go.mod" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		f, err := modfile.ParseLax(p, data, nil)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, filepath.Dir(p))
		if err != nil {
			return err
		}
		m := Module{Dir: filepath.ToSlash(rel), Path: f.Module.Mod.Path}
		for _, req := range f.Require {
			if req.Mod.Path == repoModule || strings.HasPrefix(req.Mod.Path, repoModule+"/") {
				m.Requires = append(m.Requires, req.Mod.Path)
			}
		}
		mods = append(mods, m)
		return nil
	})
	if err != nil {
		return "", nil, err
	}
	sorted, err := sortModules(mods)
	return root, sorted, err
}

func sortModules(mods []Module) ([]Module, error) {
	slices.SortFunc(mods, func(a, b Module) int { return strings.Compare(a.Dir, b.Dir) })
	var sorted []Module
	done := map[string]bool{}
	for len(sorted) < len(mods) {
		progress := false
		for _, m := range mods {
			if done[m.Path] {
				continue
			}
			ready := true
			for _, req := range m.Requires {
				ready = ready && done[req]
			}
			if ready {
				sorted = append(sorted, m)
				done[m.Path] = true
				progress = true
			}
		}
		if !progress {
			return nil, errors.New("the modules of the repository require each other in a cycle, or require one that is not in the repository")
		}
	}
	return sorted, nil
}

func command(dir string, env []string, name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	return cmd
}

func run(dir string, env []string, name string, args ...string) error {
	where := dir
	if wd, err := os.Getwd(); err == nil {
		if rel, err := filepath.Rel(wd, dir); err == nil {
			where = filepath.ToSlash(rel)
		}
	}
	fmt.Printf("[%s] %s %s\n", where, name, strings.Join(args, " "))
	cmd := command(dir, env, name, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func output(dir string, env []string, name string, args ...string) (string, error) {
	cmd := command(dir, env, name, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out)), nil
}
