# Serve the prebuilt static Go fixture as an unprivileged user.
FROM scratch
COPY --chmod=0555 echo /echo
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/echo"]
